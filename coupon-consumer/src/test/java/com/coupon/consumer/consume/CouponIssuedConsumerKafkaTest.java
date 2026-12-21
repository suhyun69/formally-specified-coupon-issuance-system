package com.coupon.consumer.consume;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.reset;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.event.CouponTopics;
import com.coupon.common.tla.TlaInvariant;
import com.coupon.consumer.domain.IssuedCouponRepository;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.json.JsonMapper;

/**
 * 내장 Kafka 와 H2 로 coupon-consumer 를 돌려 명세의 DB 쪽 불변식을 확인한다.
 */
@SpringBootTest(properties = {
        "coupon.consumer.redelivery-interval=50ms",
        "coupon.consumer.max-redelivery=3"
})
@EmbeddedKafka(partitions = 3, topics = {CouponTopics.COUPON_ISSUED, CouponTopics.COUPON_ISSUED_DLT},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class CouponIssuedConsumerKafkaTest {

    private static final long LIMIT = 10_000;

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    IssuedCouponRepository repository;

    @Autowired
    JsonMapper jsonMapper;

    @MockitoSpyBean
    IssuedCouponWriter writer;

    @AfterEach
    void resetSpy() {
        reset(writer);
    }

    @Test
    @TlaInvariant({"NoDuplicateIssuance", "IssuedMonotonic"})
    void 같은_이벤트가_여러_번_발행돼도_한_장만_발급된다() {
        long coupon = 100L;
        CouponIssuedEvent event = new CouponIssuedEvent(coupon, "u1");

        send(event);
        await().atMost(Duration.ofSeconds(30)).until(() -> repository.countByCouponId(coupon) == 1);
        send(event);
        send(event);
        send(new CouponIssuedEvent(coupon, "u2"));

        await().atMost(Duration.ofSeconds(30)).until(() -> repository.countByCouponId(coupon) == 2);
        // 뒤늦게 처리되는 중복 메시지가 있어도 값이 바뀌지 않는다 (IssuedMonotonic + 중복 없음)
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5))
                .until(() -> repository.countByCouponId(coupon) == 2);
    }

    @Test
    @TlaInvariant({"NoDuplicateIssuance", "NoOverIssuance"})
    void INSERT_후_커밋_전에_실패해_재전달돼도_한_장만_발급된다() {
        // 명세 ConsumerCrash: ConsumeAndInsert 는 끝났지만 CommitOffset 전에 실패 -> 같은 메시지 재전달
        long coupon = 200L;
        AtomicBoolean crashed = new AtomicBoolean(false);
        doAnswer(invocation -> {
            invocation.callRealMethod();
            if (crashed.compareAndSet(false, true)) {
                throw new IllegalStateException("커밋 전 장애 흉내");
            }
            return null;
        }).when(writer).insert(argThat(e -> e != null && e.couponId() == coupon));

        send(new CouponIssuedEvent(coupon, "u1"));

        await().atMost(Duration.ofSeconds(30)).until(crashed::get);
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(10))
                .until(() -> repository.countByCouponId(coupon) == 1);
    }

    @Test
    @TlaInvariant("NoOverIssuance")
    void 한도만큼의_회원_이벤트가_중복과_섞여_들어와도_dbCount_는_Limit_을_넘지_않는다() {
        // Redis 가 보장하는 것: topic 의 서로 다른 회원 수 <= Cardinality(redisUsers) <= Limit (TopicOnlyReserved,
        // RedisNoOverReserve). 컨슈머가 보장해야 하는 것: dbCount = Cardinality(dbUsers) (NoDuplicateIssuance).
        // 두 가지가 합쳐져 NoOverIssuance 가 된다. 여기서는 Limit 명의 회원 이벤트에 재발행 중복 1,000 건을 섞는다.
        long coupon = 300L;
        List<CompletableFuture<?>> sends = new ArrayList<>();
        for (int i = 1; i <= LIMIT; i++) {
            sends.add(sendAsync(new CouponIssuedEvent(coupon, "user-" + i)));
            if (i % 10 == 0) {
                sends.add(sendAsync(new CouponIssuedEvent(coupon, "user-" + i)));
            }
        }
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();

        await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(500))
                .until(() -> repository.countByCouponId(coupon) == LIMIT);
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(10))
                .until(() -> repository.countByCouponId(coupon) == LIMIT);
        assertThat(repository.countByCouponId(coupon)).isLessThanOrEqualTo(LIMIT);
    }

    private void send(CouponIssuedEvent event) {
        sendAsync(event).join();
    }

    private CompletableFuture<?> sendAsync(CouponIssuedEvent event) {
        return kafkaTemplate.send(CouponTopics.COUPON_ISSUED, event.partitionKey(), jsonMapper.writeValueAsString(event));
    }
}
