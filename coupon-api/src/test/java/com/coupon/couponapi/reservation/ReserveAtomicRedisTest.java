package com.coupon.couponapi.reservation;

import static org.assertj.core.api.Assertions.assertThat;

import com.coupon.common.tla.TlaInvariant;
import com.coupon.couponapi.campaign.Campaign;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * 실제 Redis 에서 reserve_atomic.lua 를 동시에 실행해 명세의 Redis 불변식을 확인한다.
 * 운영 한도(Limit = 10,000)에 그보다 많은 회원이 동시에 몰리는 상황이다. Docker 가 없으면 건너뛴다.
 */
@Testcontainers(disabledWithoutDocker = true)
class ReserveAtomicRedisTest {

    private static final long LIMIT = 10_000;

    @Container
    static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine")).withExposedPorts(6379);

    private static LettuceConnectionFactory connectionFactory;
    private static StringRedisTemplate redis;
    private static CouponReservationRepository reservations;

    @BeforeAll
    static void connect() {
        connectionFactory = new LettuceConnectionFactory(
                new RedisStandaloneConfiguration(REDIS.getHost(), REDIS.getMappedPort(6379)));
        connectionFactory.afterPropertiesSet();
        connectionFactory.start();
        redis = new StringRedisTemplate(connectionFactory);
        redis.afterPropertiesSet();
        reservations = new CouponReservationRepository(redis);
    }

    @AfterAll
    static void disconnect() {
        connectionFactory.destroy();
    }

    @BeforeEach
    void flush() {
        redis.execute((org.springframework.data.redis.core.RedisCallback<Object>) c -> {
            c.serverCommands().flushAll();
            return null;
        });
    }

    @Test
    @TlaInvariant({"RedisNoOverReserve", "RedisConsistent"})
    void 회원_10_500명이_동시에_요청해도_정확히_10_000명만_선점한다() throws Exception {
        long coupon = 1L;
        Campaign campaign = new Campaign(coupon, LIMIT, 1);
        List<String> users = new ArrayList<>();
        for (int i = 1; i <= 10_500; i++) {
            users.add("user-" + i);
        }

        Map<ReserveResult, Long> results = runConcurrently(users, u -> reservations.reserveAtomic(campaign, u, newRequest()).result());

        assertThat(results.get(ReserveResult.OK)).isEqualTo(LIMIT);
        assertThat(results.get(ReserveResult.SOLD_OUT)).isEqualTo(500L);
        // RedisNoOverReserve: redisCount <= Limit
        assertThat(reservations.redisCount(coupon)).isEqualTo(LIMIT);
        // RedisConsistent: redisCount = InitialIssued(0) + Cardinality(redisSlots)
        assertThat(reservations.redisSlotsSize(coupon)).isEqualTo(reservations.redisCount(coupon));
    }

    @Test
    @TlaInvariant({"RedisNoOverReserve", "RedisConsistent", "SlotExclusive"})
    void 같은_회원이_동시에_여러_번_요청해도_한_번만_선점한다() throws Exception {
        long coupon = 2L;
        Campaign campaign = new Campaign(coupon, LIMIT, 1);
        List<String> sameUser = java.util.Collections.nCopies(200, "user-1");

        Map<ReserveResult, Long> results = runConcurrently(sameUser, u -> reservations.reserveAtomic(campaign, u, newRequest()).result());

        assertThat(results.get(ReserveResult.OK)).isEqualTo(1L);
        assertThat(results.get(ReserveResult.MEMBER_LIMIT)).isEqualTo(199L);
        assertThat(reservations.redisCount(coupon)).isEqualTo(1L);
        assertThat(reservations.redisSlotsSize(coupon)).isEqualTo(1L);
    }

    @Test
    @TlaInvariant("RedisConsistent")
    void PublishFailCompensate_는_선점_하나만_되돌리고_두_번_실행해도_한_번만_줄인다() {
        long coupon = 3L;
        Campaign campaign = new Campaign(coupon, LIMIT, 1);
        assertThat(reservations.reserveAtomic(campaign, "user-1", "r1")).isEqualTo(Reservation.ok(1));
        assertThat(reservations.reserveAtomic(campaign, "user-2", newRequest())).isEqualTo(Reservation.ok(1));

        assertThat(reservations.publishFailCompensate(coupon, "user-1", 1, "r1")).isTrue();
        assertThat(reservations.publishFailCompensate(coupon, "user-1", 1, "r1")).isFalse();

        assertThat(reservations.redisCount(coupon)).isEqualTo(1L);
        assertThat(reservations.isReserved(coupon, "user-1", 1)).isFalse();
        assertThat(reservations.isReserved(coupon, "user-2", 1)).isTrue();
        // 보상한 뒤에는 같은 회원이 다시 선점할 수 있다
        assertThat(reservations.reserveAtomic(campaign, "user-1", newRequest())).isEqualTo(Reservation.ok(1));
    }

    @Test
    @TlaInvariant("RedisNoOverReserve")
    void 매진_직전_보상과_선점이_섞여도_한도를_넘지_않는다() throws Exception {
        long coupon = 4L;
        Campaign campaign = new Campaign(coupon, 3, 1);
        List<Callable<Object>> tasks = new ArrayList<>();
        for (int i = 1; i <= 300; i++) {
            String u = "user-" + i;
            tasks.add(() -> {
                String request = newRequest();
                if (reservations.reserveAtomic(campaign, u, request).result() == ReserveResult.OK
                        && u.hashCode() % 2 == 0) {
                    reservations.publishFailCompensate(coupon, u, 1, request);
                }
                long count = reservations.redisCount(coupon);
                assertThat(count).isLessThanOrEqualTo(3L);
                return null;
            });
        }
        ExecutorService pool = Executors.newFixedThreadPool(32);
        try {
            for (Future<Object> f : pool.invokeAll(tasks)) {
                f.get();
            }
        } finally {
            pool.shutdown();
        }
        assertThat(reservations.redisCount(coupon)).isLessThanOrEqualTo(3L);
        assertThat(reservations.redisSlotsSize(coupon)).isEqualTo(reservations.redisCount(coupon));
    }

    @Test
    @TlaInvariant({"SlotExclusive", "RedisConsistent"})
    void 회원별_한도가_3장이면_동시에_요청해도_서로_다른_자리_3개만_선점한다() throws Exception {
        long coupon = 5L;
        Campaign campaign = new Campaign(coupon, LIMIT, 3);
        ExecutorService pool = Executors.newFixedThreadPool(64);
        List<Integer> slots = new ArrayList<>();
        try {
            List<Callable<Reservation>> tasks =
                    java.util.Collections.nCopies(200, () -> reservations.reserveAtomic(campaign, "user-1", newRequest()));
            for (Future<Reservation> f : pool.invokeAll(tasks)) {
                if (f.get().result() == ReserveResult.OK) {
                    slots.add(f.get().slot());
                }
            }
        } finally {
            pool.shutdown();
        }
        assertThat(slots).containsExactlyInAnyOrder(1, 2, 3);
        assertThat(reservations.redisCount(coupon)).isEqualTo(3L);
        assertThat(reservations.redisSlotsSize(coupon)).isEqualTo(3L);
    }

    @Test
    void 보상한_자리는_그_회원이_다시_선점한다() {
        Campaign campaign = new Campaign(6L, LIMIT, 2);
        assertThat(reservations.reserveAtomic(campaign, "user-1", "r1")).isEqualTo(Reservation.ok(1));
        assertThat(reservations.reserveAtomic(campaign, "user-1", "r2")).isEqualTo(Reservation.ok(2));
        assertThat(reservations.reserveAtomic(campaign, "user-1", newRequest())).isEqualTo(Reservation.MEMBER_LIMIT);

        assertThat(reservations.publishFailCompensate(6L, "user-1", 1, "r1")).isTrue();

        assertThat(reservations.reserveAtomic(campaign, "user-1", newRequest())).isEqualTo(Reservation.ok(1));
    }

    @Test
    void 캠페인마다_총_한도가_따로_적용된다() {
        Campaign one = new Campaign(7L, 1, 1);
        Campaign two = new Campaign(8L, 2, 1);
        assertThat(reservations.reserveAtomic(one, "user-1", newRequest()).result()).isEqualTo(ReserveResult.OK);
        assertThat(reservations.reserveAtomic(one, "user-2", newRequest()).result()).isEqualTo(ReserveResult.SOLD_OUT);
        assertThat(reservations.reserveAtomic(two, "user-1", newRequest()).result()).isEqualTo(ReserveResult.OK);
        assertThat(reservations.reserveAtomic(two, "user-2", newRequest()).result()).isEqualTo(ReserveResult.OK);
        assertThat(reservations.reserveAtomic(two, "user-3", newRequest()).result()).isEqualTo(ReserveResult.SOLD_OUT);
    }

    @Test
    @TlaInvariant({"OneReservationPerRequest", "RedisConsistent"})
    void 같은_요청을_동시에_200번_보내도_한_자리만_선점하고_나머지는_그_자리를_재사용한다() throws Exception {
        Campaign campaign = new Campaign(9L, LIMIT, 3);
        List<String> sameUser = java.util.Collections.nCopies(200, "user-1");

        Map<ReserveResult, Long> results =
                runConcurrently(sameUser, u -> reservations.reserveAtomic(campaign, u, "r1").result());

        assertThat(results).isEqualTo(Map.of(ReserveResult.OK, 1L, ReserveResult.REPLAYED, 199L));
        assertThat(reservations.redisCount(9L)).isEqualTo(1L);
        assertThat(reservations.redisSlotsSize(9L)).isEqualTo(1L);
    }

    @Test
    @TlaInvariant("OneReservationPerRequest")
    void 한도가_찬_뒤에도_이미_선점한_요청의_재시도는_원래_자리를_돌려받는다() {
        Campaign campaign = new Campaign(10L, 2, 2);
        assertThat(reservations.reserveAtomic(campaign, "user-1", "r1")).isEqualTo(Reservation.ok(1));
        assertThat(reservations.reserveAtomic(campaign, "user-1", "r2")).isEqualTo(Reservation.ok(2));

        assertThat(reservations.reserveAtomic(campaign, "user-1", "r2")).isEqualTo(Reservation.replayed(2));
        assertThat(reservations.reserveAtomic(campaign, "user-1", "r3")).isEqualTo(Reservation.MEMBER_LIMIT);
        // 요청 ID 는 회원마다 따로 본다
        assertThat(reservations.reserveAtomic(campaign, "user-2", "r1")).isEqualTo(Reservation.SOLD_OUT);
    }

    @Test
    @TlaInvariant({"TopicOnlyReserved", "RedisConsistent"})
    void 재사용된_자리와_다른_요청의_자리는_보상하지_않는다() {
        Campaign campaign = new Campaign(11L, LIMIT, 2);
        reservations.reserveAtomic(campaign, "user-1", "r1");
        assertThat(reservations.publishFailCompensate(11L, "user-1", 1, "r2")).isFalse();

        reservations.reserveAtomic(campaign, "user-1", "r1"); // 재시도가 자리를 재사용
        assertThat(reservations.publishFailCompensate(11L, "user-1", 1, "r1")).isFalse();

        assertThat(reservations.isReserved(11L, "user-1", 1)).isTrue();
        assertThat(reservations.redisCount(11L)).isEqualTo(1L);
    }

    private static String newRequest() {
        return java.util.UUID.randomUUID().toString();
    }

    private static Map<ReserveResult, Long> runConcurrently(List<String> users,
                                                            Function<String, ReserveResult> action) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(64);
        try {
            List<Callable<ReserveResult>> tasks = users.stream()
                    .map(u -> (Callable<ReserveResult>) () -> action.apply(u))
                    .toList();
            List<ReserveResult> results = new ArrayList<>();
            for (Future<ReserveResult> f : pool.invokeAll(tasks)) {
                results.add(f.get());
            }
            return results.stream().collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
        } finally {
            pool.shutdown();
        }
    }
}
