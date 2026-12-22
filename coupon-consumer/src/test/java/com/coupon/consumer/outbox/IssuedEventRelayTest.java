package com.coupon.consumer.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;

import com.coupon.common.event.CouponIssueConfirmedEvent;
import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.event.CouponTopics;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaInvariant;
import com.coupon.consumer.campaign.CampaignService;
import com.coupon.consumer.consume.CouponIssuedConsumer;
import com.coupon.consumer.consume.InsertResult;
import com.coupon.common.campaign.IssuePeriod;
import com.coupon.consumer.domain.IssuedCouponRepository;
import com.coupon.consumer.domain.OutboxRepository;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.json.JsonMapper;

/**
 * 명세 R10: 발급 이벤트와 발급 내역이 일치하는지 실제 DB 와 내장 Kafka 로 확인한다.
 * 릴레이는 테스트가 직접 부른다 (스케줄은 사실상 꺼 둔다).
 */
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:relay;DB_CLOSE_DELAY=-1",
        "coupon.outbox.interval=1d",
        "coupon.outbox.batch-size=50",
        "coupon.outbox.ack-timeout=500ms"
})
@EmbeddedKafka(partitions = 3, topics = {CouponTopics.COUPON_ISSUED, CouponTopics.COUPON_ISSUED_DLT,
        CouponTopics.COUPON_ISSUE_CONFIRMED}, bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class IssuedEventRelayTest {

    @Autowired
    IssuedEventRelay relay;

    @Autowired
    CouponIssuedConsumer consumer;

    @Autowired
    CampaignService campaignService;

    @Autowired
    IssuedCouponRepository coupons;

    @MockitoSpyBean
    OutboxRepository outbox;

    @MockitoSpyBean
    KafkaTemplate<?, ?> kafkaTemplate; // Spring Boot 가 이 타입으로 등록한다

    @Autowired
    ConsumerFactory<String, String> consumerFactory;

    @Autowired
    JsonMapper jsonMapper;

    @AfterEach
    void drain() {
        reset(outbox, kafkaTemplate);
        relay.relay();
        assertThat(outbox.count()).isZero();
    }

    @Test
    @TlaInvariant({"EventHasCoupon", "ConsistentWhenDrained", "EveryCouponAnnounced"})
    void 거절되거나_중복된_요청은_이벤트가_없고_자리를_옮긴_쿠폰은_실제_자리로_나간다() {
        long coupon = 1L;
        start(coupon, 3, 2);
        assertThat(issue(coupon, "u1", 1, "r1")).isEqualTo(InsertResult.INSERTED);
        assertThat(issue(coupon, "u1", 1, "r1")).isEqualTo(InsertResult.DUPLICATE_IGNORED);
        assertThat(issue(coupon, "u1", 1, "r2")).isEqualTo(InsertResult.INSERTED); // 2번 자리로 옮김
        assertThat(issue(coupon, "u1", 1, "r3")).isEqualTo(InsertResult.REJECTED_BY_MEMBER_LIMIT);
        assertThat(issue(coupon, "u2", 1, "r1")).isEqualTo(InsertResult.INSERTED);
        assertThat(issue(coupon, "u3", 1, "r1")).isEqualTo(InsertResult.REJECTED_BY_DB_LIMIT);

        relay.relay();

        List<CouponIssueConfirmedEvent> events = events(coupon);
        assertThat(events).hasSize(3);
        assertThat(events).containsExactlyInAnyOrderElementsOf(issued(coupon));
        assertThat(events).filteredOn(e -> e.requestId().equals("r2")).extracting(CouponIssueConfirmedEvent::slot)
                .containsExactly(2);
    }

    @Test
    @TlaInvariant({"CouponHasEvent", "EveryCouponAnnounced"})
    void 발행에_실패하거나_ack_가_늦으면_outbox_에_남았다가_다시_나간다() {
        long coupon = 2L;
        start(coupon, 100, 1);
        for (int i = 1; i <= 10; i++) {
            issue(coupon, "u" + i, 1, "r1");
        }
        doReturn(CompletableFuture.failedFuture(new KafkaException("발행 실패 흉내")))
                .when(typed(kafkaTemplate)).send(anyString(), eq(coupon + ":u3"), anyString());
        doReturn(new CompletableFuture<>())
                .when(typed(kafkaTemplate)).send(anyString(), eq(coupon + ":u5"), anyString());
        relay.relay();
        assertThat(outbox.countByCouponId(coupon)).isEqualTo(2); // 확인된 8건만 지운다

        reset(kafkaTemplate);
        doThrow(new KafkaException("브로커에 닿지 못함 흉내"))
                .when(typed(kafkaTemplate)).send(anyString(), anyString(), anyString());
        relay.relay();
        assertThat(outbox.countByCouponId(coupon)).isEqualTo(2);

        reset(kafkaTemplate);
        relay.relay();
        assertThat(outbox.countByCouponId(coupon)).isZero();
        assertThat(events(coupon)).containsExactlyInAnyOrderElementsOf(issued(coupon));
    }

    @Test
    @TlaInvariant({"CouponHasEvent", "EventHasCoupon"})
    void 보낸_뒤_지우기_전에_죽으면_같은_ID_로_다시_나간다() {
        long coupon = 3L;
        start(coupon, 100, 1);
        issue(coupon, "u1", 1, "r1");
        doThrow(new IllegalStateException("지우기 전 종료 흉내")).when(outbox).deleteByIds(anyCollection());
        relay.relay();
        assertThat(outbox.countByCouponId(coupon)).isEqualTo(1);

        reset(outbox);
        relay.relay();

        List<CouponIssueConfirmedEvent> events = events(coupon);
        assertThat(events).hasSize(2);
        assertThat(new HashSet<>(events)).containsExactlyInAnyOrderElementsOf(issued(coupon));
    }

    @Test
    @TlaInvariant({"ConsistentWhenDrained", "EventHasCoupon"})
    void 발급과_여러_릴레이가_동시에_돌아도_정확히_한_번씩_나간다() throws Exception {
        long coupon = 4L;
        start(coupon, 400, 1);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Callable<Object>> tasks = new ArrayList<>();
            for (int i = 1; i <= 500; i++) {
                String user = "u" + i;
                tasks.add(() -> issue(coupon, user, 1, "r1"));
                if (i % 10 == 0) {
                    tasks.add(() -> {
                        relay.relay();
                        return null;
                    });
                }
            }
            for (Future<Object> f : pool.invokeAll(tasks)) {
                f.get();
            }
        } finally {
            pool.shutdown();
        }
        relay.relay();

        assertThat(coupons.countByCouponId(coupon)).isEqualTo(400);
        assertThat(outbox.countByCouponId(coupon)).isZero();
        // 장애가 없으면 SKIP LOCKED 덕분에 중복도 없다
        assertThat(events(coupon)).hasSize(400).containsExactlyInAnyOrderElementsOf(issued(coupon));
    }

    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, String> typed(KafkaTemplate<?, ?> template) {
        return (KafkaTemplate<String, String>) template;
    }

    private InsertResult issue(long coupon, String user, int slot, String requestId) {
        return consumer.consumeAndInsert(new CouponIssuedEvent(coupon, user, slot, requestId));
    }

    private void start(long coupon, long totalLimit, int perMemberLimit) {
        campaignService.create(coupon, "campaign-" + coupon, totalLimit, perMemberLimit, MemberGrade.ALL,
                IssuePeriod.ALWAYS);
        campaignService.start(coupon);
    }

    /** DB 의 발급 내역을 이벤트 모양으로. */
    private List<CouponIssueConfirmedEvent> issued(long coupon) {
        return coupons.findAll().stream().filter(c -> c.getCouponId() == coupon)
                .map(c -> new CouponIssueConfirmedEvent(c.getId(), c.getCouponId(), c.getMemberId(), c.getSlot(),
                        c.getRequestId(), c.getIssuedAt()))
                .toList();
    }

    /** 토픽을 처음부터 끝까지 읽은 이 쿠폰의 이벤트. */
    private List<CouponIssueConfirmedEvent> events(long coupon) {
        List<CouponIssueConfirmedEvent> events = new ArrayList<>();
        try (Consumer<String, String> reader = consumerFactory.createConsumer("reader", "reader")) {
            var partitions = reader.partitionsFor(CouponTopics.COUPON_ISSUE_CONFIRMED).stream()
                    .map(p -> new org.apache.kafka.common.TopicPartition(p.topic(), p.partition())).toList();
            reader.assign(partitions);
            reader.seekToBeginning(partitions);
            var end = reader.endOffsets(partitions);
            while (partitions.stream().anyMatch(p -> reader.position(p) < end.get(p))) {
                reader.poll(Duration.ofMillis(200)).forEach(r ->
                        events.add(jsonMapper.readValue(r.value(), CouponIssueConfirmedEvent.class)));
            }
        }
        return events.stream().filter(e -> e.couponId() == coupon).toList();
    }
}
