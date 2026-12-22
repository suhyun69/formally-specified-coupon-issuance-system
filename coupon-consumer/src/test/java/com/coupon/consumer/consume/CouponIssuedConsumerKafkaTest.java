package com.coupon.consumer.consume;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.reset;

import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.event.CouponTopics;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaInvariant;
import com.coupon.consumer.campaign.CampaignService;
import com.coupon.consumer.domain.Campaign;
import com.coupon.consumer.domain.CampaignRepository;
import com.coupon.consumer.domain.IssuedCoupon;
import com.coupon.consumer.domain.IssuedCouponRepository;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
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
    CampaignRepository campaigns;

    @Autowired
    ConsumerFactory<String, String> consumerFactory;

    @Autowired
    CampaignService campaignService;

    @Autowired
    CouponIssuedConsumer consumer;

    @Autowired
    KafkaListenerEndpointRegistry listeners;

    @Autowired
    KafkaAdmin kafkaAdmin;

    @Value("${spring.kafka.consumer.group-id}")
    String groupId;

    @MockitoSpyBean
    IssuedCouponWriter writer;

    @AfterEach
    void resetSpy() {
        reset(writer, campaigns);
    }

    @Test
    @TlaInvariant({"NoDuplicateIssuance", "IssuedMonotonic"})
    void 같은_이벤트가_여러_번_발행돼도_한_장만_발급된다() {
        long coupon = 100L;
        startCampaign(coupon, LIMIT, 1);
        CouponIssuedEvent event = new CouponIssuedEvent(coupon, "u1", 1, "r1");

        send(event);
        await().atMost(Duration.ofSeconds(30)).until(() -> repository.countByCouponId(coupon) == 1);
        send(event);
        send(event);
        send(new CouponIssuedEvent(coupon, "u2", 1, "r1"));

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
        startCampaign(coupon, LIMIT, 1);
        AtomicBoolean crashed = new AtomicBoolean(false);
        doAnswer(invocation -> {
            invocation.callRealMethod();
            if (crashed.compareAndSet(false, true)) {
                throw new IllegalStateException("커밋 전 장애 흉내");
            }
            return null;
        }).when(writer).insert(argThat(e -> e != null && e.couponId() == coupon));

        send(new CouponIssuedEvent(coupon, "u1", 1, "r1"));

        await().atMost(Duration.ofSeconds(30)).until(crashed::get);
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(10))
                .until(() -> repository.countByCouponId(coupon) == 1);
    }

    @Test
    @TlaInvariant("NoOverIssuance")
    void Redis_가_한도보다_많은_회원을_통과시켜도_dbCount_는_Limit_을_넘지_않는다() {
        // 명세 RedisDataLoss 뒤의 상황: Redis 가 이미 발급한 자리를 잃어 Limit 보다 많은 서로 다른 회원이
        // 토픽에 들어온다. 여기에 재발행 중복 1,000 건을 섞는다. DbLimitGuard 가 Limit 번째 이후를 거절해야 한다.
        long coupon = 300L;
        startCampaign(coupon, LIMIT, 1);
        List<CompletableFuture<?>> sends = new ArrayList<>();
        for (int i = 1; i <= LIMIT + 300; i++) {
            sends.add(sendAsync(new CouponIssuedEvent(coupon, "user-" + i, 1, "r1")));
            if (i % 10 == 0) {
                sends.add(sendAsync(new CouponIssuedEvent(coupon, "user-" + i, 1, "r1")));
            }
        }
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();

        await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(500))
                .until(() -> repository.countByCouponId(coupon) == LIMIT);
        // 남은 메시지가 모두 처리될 때까지 기다린 뒤에도 그대로여야 한다
        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(15))
                .until(() -> repository.countByCouponId(coupon) == LIMIT);
        assertThat(campaigns.findById(coupon)).get()
                .extracting(Campaign::getIssued).isEqualTo(LIMIT);
    }

    @Test
    @TlaInvariant({"NoOverIssuance", "NoDuplicateIssuance"})
    void 여러_컨슈머가_동시에_INSERT_해도_DB_가_한도를_지킨다() throws Exception {
        // 리밸런스 중 같은 쿠폰을 여러 컨슈머가 동시에 처리하는 경우. Redis 유실로 Limit + 500 명이 들어왔다.
        long coupon = 400L;
        startCampaign(coupon, LIMIT, 1);
        List<Callable<InsertResult>> tasks = new ArrayList<>();
        for (int i = 1; i <= LIMIT + 500; i++) {
            CouponIssuedEvent event = new CouponIssuedEvent(coupon, "user-" + i, 1, "r1");
            tasks.add(() -> consumer.consumeAndInsert(event));
            if (i % 20 == 0) {
                tasks.add(() -> consumer.consumeAndInsert(event)); // 같은 회원의 중복 메시지
            }
        }
        ExecutorService pool = Executors.newFixedThreadPool(16);
        Map<InsertResult, Long> results;
        try {
            List<InsertResult> outcomes = new ArrayList<>();
            for (Future<InsertResult> f : pool.invokeAll(tasks)) {
                outcomes.add(f.get());
            }
            results = outcomes.stream().collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
        } finally {
            pool.shutdown();
        }

        assertThat(results.get(InsertResult.INSERTED)).isEqualTo(LIMIT);
        assertThat(repository.countByCouponId(coupon)).isEqualTo(LIMIT);
        assertThat(campaigns.findById(coupon)).get()
                .extracting(Campaign::getIssued).isEqualTo(LIMIT);
    }

    @Test
    @TlaInvariant({"MemberLimit", "NoDuplicateSlot"})
    void 회원별_한도가_2장이면_재전달과_중복이_섞여도_회원당_2장까지만_발급된다() {
        // 명세 RedisDataLoss 뒤의 상황: Redis 가 자리를 잃어 같은 (회원, 자리) 가 다시 발행된다.
        long coupon = 500L;
        startCampaign(coupon, LIMIT, 2);
        for (int round = 0; round < 3; round++) {
            send(new CouponIssuedEvent(coupon, "u1", 1, "r1"));
            send(new CouponIssuedEvent(coupon, "u1", 2, "r2"));
        }
        send(new CouponIssuedEvent(coupon, "u2", 1, "r1")); // 같은 파티션의 마지막 메시지

        await().atMost(Duration.ofSeconds(30)).until(() -> repository.countByCouponIdAndMemberId(coupon, "u2") == 1);
        assertThat(repository.countByCouponIdAndMemberId(coupon, "u1")).isEqualTo(2);
        assertThat(campaigns.findById(coupon)).get().extracting(Campaign::getIssued).isEqualTo(3L);
    }

    @Test
    @TlaInvariant("MemberLimit")
    void 회원별_한도를_벗어난_자리나_시작하지_않은_캠페인의_이벤트는_발급하지_않는다() {
        long coupon = 600L;
        startCampaign(coupon, LIMIT, 1);
        campaigns.saveAndFlush(new Campaign(601L, "시작 전", LIMIT, 1, MemberGrade.ALL, IssuePeriod.ALWAYS));

        assertThatThrownBy(() -> consumer.consumeAndInsert(new CouponIssuedEvent(coupon, "u1", 2, "r2")))
                .isInstanceOf(InvalidIssueEventException.class);
        assertThatThrownBy(() -> consumer.consumeAndInsert(new CouponIssuedEvent(601L, "u1", 1, "r1")))
                .isInstanceOf(InvalidIssueEventException.class);
        assertThatThrownBy(() -> consumer.consumeAndInsert(new CouponIssuedEvent(602L, "u1", 1, "r1")))
                .isInstanceOf(InvalidIssueEventException.class);

        assertThat(repository.countByCouponId(coupon)).isZero();
        assertThat(repository.countByCouponId(601L)).isZero();
        assertThat(repository.countByCouponId(602L)).isZero();
    }

    @Test
    @TlaInvariant({"OneIssuePerRequest", "MemberLimit"})
    void Redis_가_요청_ID_를_잃어_같은_요청이_다른_자리로_와도_한_장만_발급된다() {
        long coupon = 700L;
        startCampaign(coupon, LIMIT, 2);
        send(new CouponIssuedEvent(coupon, "u1", 1, "r1"));
        send(new CouponIssuedEvent(coupon, "u1", 2, "r1")); // 유실 뒤의 재시도
        send(new CouponIssuedEvent(coupon, "u2", 1, "r1")); // 요청 ID 는 회원마다 따로 본다

        await().atMost(Duration.ofSeconds(30)).until(() -> repository.countByCouponIdAndMemberId(coupon, "u2") == 1);
        assertThat(repository.countByCouponIdAndMemberId(coupon, "u1")).isEqualTo(1);
        // 거절된 INSERT 는 campaign.issued 도 되돌린다
        assertThat(campaigns.findById(coupon)).get().extracting(Campaign::getIssued).isEqualTo(2L);
    }

    @Test
    @TlaInvariant({"EveryEventAccountedFor", "QuantityMatchesCoupons"})
    void 수량_차감이_계속_실패하면_쿠폰도_수량도_그대로이고_DLT_에_남는다() {
        long coupon = 800L;
        startCampaign(coupon, LIMIT, 1);
        doAnswer(invocation -> {
            throw new IllegalStateException("수량 차감 실패 흉내");
        }).when(campaigns).incrementIfAvailable(coupon);

        try (Consumer<String, String> dlt = consumerFactory.createConsumer("dlt-test", "dlt-test")) {
            dlt.subscribe(List.of(CouponTopics.COUPON_ISSUED_DLT));
            send(new CouponIssuedEvent(coupon, "u1", 1, "r1"));

            List<String> deadLetters = new ArrayList<>();
            await().atMost(Duration.ofSeconds(30)).until(() -> {
                dlt.poll(Duration.ofMillis(200)).forEach(r -> deadLetters.add(r.value()));
                return deadLetters.stream().anyMatch(v -> v.contains("\"couponId\":800"));
            });
        }

        assertThat(repository.countByCouponId(coupon)).isZero();
        assertThat(campaigns.findById(coupon)).get().extracting(Campaign::getIssued).isEqualTo(0L);
    }

    @Test
    @TlaInvariant({"OneIssuePerRequest", "QuantityMatchesCoupons", "DuplicateMeansIssued"})
    void 같은_이벤트를_여러_컨슈머가_동시에_처리해도_한_번만_INSERT_된다() throws Exception {
        long coupon = 900L;
        int requests = 200;
        int copies = 8;
        startCampaign(coupon, LIMIT, 1);
        ExecutorService pool = Executors.newFixedThreadPool(copies);
        List<InsertResult> outcomes = new ArrayList<>();
        try {
            for (int i = 1; i <= requests; i++) {
                CouponIssuedEvent event = new CouponIssuedEvent(coupon, "user-" + i, 1, "r1");
                CyclicBarrier together = new CyclicBarrier(copies);
                List<Callable<InsertResult>> tasks = java.util.Collections.nCopies(copies, () -> {
                    together.await();
                    return consumer.consumeAndInsert(event);
                });
                for (Future<InsertResult> f : pool.invokeAll(tasks)) {
                    outcomes.add(f.get());
                }
            }
        } finally {
            pool.shutdown();
        }

        assertThat(outcomes.stream().filter(r -> r == InsertResult.INSERTED)).hasSize(requests);
        assertThat(outcomes.stream().filter(r -> r == InsertResult.DUPLICATE_IGNORED)).hasSize(requests * (copies - 1));
        assertThat(repository.countByCouponId(coupon)).isEqualTo(requests);
        assertThat(campaigns.findById(coupon)).get().extracting(Campaign::getIssued).isEqualTo((long) requests);
    }

    @Test
    @TlaInvariant({"OneIssuePerRequest", "QuantityMatchesCoupons", "IssuedMonotonic", "EveryMessageHandled"})
    void 오프셋이_처음으로_되돌아가_모두_다시_소비해도_쿠폰과_수량이_그대로다() throws Exception {
        long coupon = 1000L;
        int requests = 300;
        startCampaign(coupon, LIMIT, 1);
        for (int i = 1; i <= requests; i++) {
            send(new CouponIssuedEvent(coupon, "user-" + i, 1, "r1"));
        }
        await().atMost(Duration.ofSeconds(30)).until(() -> repository.countByCouponId(coupon) == requests);
        List<Long> before = repository.findAll().stream().filter(c -> c.getCouponId() == coupon)
                .map(IssuedCoupon::getId).sorted().toList();

        listeners.stop();
        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            Map<TopicPartition, OffsetAndMetadata> start = new java.util.HashMap<>();
            for (int p = 0; p < 3; p++) {
                start.put(new TopicPartition(CouponTopics.COUPON_ISSUED, p), new OffsetAndMetadata(0));
            }
            await().atMost(Duration.ofSeconds(30)).ignoreExceptions().until(() -> {
                admin.alterConsumerGroupOffsets(groupId, start).all().get(); // 그룹이 비어야 성공한다
                return true;
            });
            listeners.start();
            await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(300)).until(() -> lag(admin) == 0);
        } finally {
            listeners.start();
        }

        // 적어도 이 쿠폰의 이벤트는 모두 두 번씩 처리됐다
        org.mockito.Mockito.verify(writer, org.mockito.Mockito.times(requests * 2))
                .insert(argThat(e -> e != null && e.couponId() == coupon));
        assertThat(repository.findAll().stream().filter(c -> c.getCouponId() == coupon)
                .map(IssuedCoupon::getId).sorted().toList()).isEqualTo(before);
        assertThat(campaigns.findById(coupon)).get().extracting(Campaign::getIssued).isEqualTo((long) requests);
    }

    @Test
    @TlaInvariant({"RejectedOnlyAtLimit", "DuplicateMeansIssued", "MemberLimit"})
    void Redis_유실로_다른_요청이_같은_자리로_오면_한도까지는_빈_자리에_발급한다() {
        long coupon = 1100L;
        startCampaign(coupon, LIMIT, 2);
        CouponIssuedEvent first = new CouponIssuedEvent(coupon, "u1", 1, "r1");
        CouponIssuedEvent second = new CouponIssuedEvent(coupon, "u1", 1, "r2");

        assertThat(consumer.consumeAndInsert(first)).isEqualTo(InsertResult.INSERTED);
        assertThat(consumer.consumeAndInsert(first)).isEqualTo(InsertResult.DUPLICATE_IGNORED);
        assertThat(consumer.consumeAndInsert(second)).isEqualTo(InsertResult.INSERTED);
        // 자리를 옮겨 넣은 요청도 다시 받으면 중복이다
        assertThat(consumer.consumeAndInsert(second)).isEqualTo(InsertResult.DUPLICATE_IGNORED);
        assertThat(consumer.consumeAndInsert(new CouponIssuedEvent(coupon, "u1", 1, "r3")))
                .isEqualTo(InsertResult.REJECTED_BY_MEMBER_LIMIT);
        assertThat(repository.findUsedSlots(coupon, "u1")).containsExactlyInAnyOrder(1, 2);
        assertThat(campaigns.findById(coupon)).get().extracting(Campaign::getIssued).isEqualTo(2L);
    }

    @Test
    @TlaInvariant({"RejectedOnlyAtLimit", "NoDuplicateSlot", "OneIssuePerRequest", "QuantityMatchesCoupons"})
    void 같은_자리로_온_여러_요청을_동시에_처리해도_정확히_회원별_한도만큼_발급된다() throws Exception {
        long coupon = 1200L;
        int members = 100;
        int perMemberLimit = 3;
        startCampaign(coupon, LIMIT, perMemberLimit);
        ExecutorService pool = Executors.newFixedThreadPool(10);
        List<InsertResult> outcomes = new ArrayList<>();
        try {
            for (int i = 1; i <= members; i++) {
                String user = "user-" + i;
                CyclicBarrier together = new CyclicBarrier(10);
                List<Callable<InsertResult>> tasks = new ArrayList<>();
                for (int n = 0; n < 10; n++) {
                    // 요청 5 개가 두 번씩, 모두 1번 자리로 온다
                    CouponIssuedEvent event = new CouponIssuedEvent(coupon, user, 1, "r" + n % 5);
                    tasks.add(() -> {
                        together.await();
                        return consumer.consumeAndInsert(event);
                    });
                }
                for (Future<InsertResult> f : pool.invokeAll(tasks)) {
                    outcomes.add(f.get());
                }
                assertThat(repository.findUsedSlots(coupon, user)).containsExactlyInAnyOrder(1, 2, 3);
            }
        } finally {
            pool.shutdown();
        }

        long expected = (long) members * perMemberLimit;
        assertThat(outcomes.stream().filter(r -> r == InsertResult.INSERTED)).hasSize((int) expected);
        assertThat(repository.countByCouponId(coupon)).isEqualTo(expected);
        assertThat(campaigns.findById(coupon)).get().extracting(Campaign::getIssued).isEqualTo(expected);
    }

    private long lag(AdminClient admin) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed =
                admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get();
        Map<TopicPartition, OffsetSpec> latest = new java.util.HashMap<>();
        for (int p = 0; p < 3; p++) {
            latest.put(new TopicPartition(CouponTopics.COUPON_ISSUED, p), OffsetSpec.latest());
        }
        long lag = 0;
        for (var end : admin.listOffsets(latest).all().get().entrySet()) {
            lag += end.getValue().offset() - committed.get(end.getKey()).offset();
        }
        return lag;
    }

    private void startCampaign(long coupon, long totalLimit, int perMemberLimit) {
        campaignService.create(coupon, "campaign-" + coupon, totalLimit, perMemberLimit, MemberGrade.ALL, IssuePeriod.ALWAYS);
        campaignService.start(coupon);
    }

    private void send(CouponIssuedEvent event) {
        sendAsync(event).join();
    }

    private CompletableFuture<?> sendAsync(CouponIssuedEvent event) {
        return kafkaTemplate.send(CouponTopics.COUPON_ISSUED, event.partitionKey(), jsonMapper.writeValueAsString(event));
    }
}
