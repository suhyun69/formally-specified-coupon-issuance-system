package com.coupon.couponapi.reservation;

import static org.assertj.core.api.Assertions.assertThat;

import com.coupon.common.tla.TlaInvariant;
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
        reservations = new CouponReservationRepository(redis, LIMIT);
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
        List<String> users = new ArrayList<>();
        for (int i = 1; i <= 10_500; i++) {
            users.add("user-" + i);
        }

        Map<ReserveResult, Long> results = runConcurrently(users, u -> reservations.reserveAtomic(coupon, u));

        assertThat(results.get(ReserveResult.OK)).isEqualTo(LIMIT);
        assertThat(results.get(ReserveResult.SOLD_OUT)).isEqualTo(500L);
        // RedisNoOverReserve: redisCount <= Limit
        assertThat(reservations.redisCount(coupon)).isEqualTo(LIMIT);
        // RedisConsistent: redisCount = InitialIssued(0) + Cardinality(redisUsers)
        assertThat(reservations.redisUsersSize(coupon)).isEqualTo(reservations.redisCount(coupon));
    }

    @Test
    @TlaInvariant({"RedisNoOverReserve", "RedisConsistent"})
    void 같은_회원이_동시에_여러_번_요청해도_한_번만_선점한다() throws Exception {
        long coupon = 2L;
        List<String> sameUser = java.util.Collections.nCopies(200, "user-1");

        Map<ReserveResult, Long> results = runConcurrently(sameUser, u -> reservations.reserveAtomic(coupon, u));

        assertThat(results.get(ReserveResult.OK)).isEqualTo(1L);
        assertThat(results.get(ReserveResult.DUPLICATE)).isEqualTo(199L);
        assertThat(reservations.redisCount(coupon)).isEqualTo(1L);
        assertThat(reservations.redisUsersSize(coupon)).isEqualTo(1L);
    }

    @Test
    @TlaInvariant("RedisConsistent")
    void PublishFailCompensate_는_선점_하나만_되돌리고_두_번_실행해도_한_번만_줄인다() {
        long coupon = 3L;
        assertThat(reservations.reserveAtomic(coupon, "user-1")).isEqualTo(ReserveResult.OK);
        assertThat(reservations.reserveAtomic(coupon, "user-2")).isEqualTo(ReserveResult.OK);

        assertThat(reservations.publishFailCompensate(coupon, "user-1")).isTrue();
        assertThat(reservations.publishFailCompensate(coupon, "user-1")).isFalse();

        assertThat(reservations.redisCount(coupon)).isEqualTo(1L);
        assertThat(reservations.isReserved(coupon, "user-1")).isFalse();
        assertThat(reservations.isReserved(coupon, "user-2")).isTrue();
        // 보상한 뒤에는 같은 회원이 다시 선점할 수 있다
        assertThat(reservations.reserveAtomic(coupon, "user-1")).isEqualTo(ReserveResult.OK);
    }

    @Test
    @TlaInvariant("RedisNoOverReserve")
    void 매진_직전_보상과_선점이_섞여도_한도를_넘지_않는다() throws Exception {
        long coupon = 4L;
        CouponReservationRepository small = new CouponReservationRepository(redis, 3);
        List<Callable<Object>> tasks = new ArrayList<>();
        for (int i = 1; i <= 300; i++) {
            String u = "user-" + i;
            tasks.add(() -> {
                if (small.reserveAtomic(coupon, u) == ReserveResult.OK && u.hashCode() % 2 == 0) {
                    small.publishFailCompensate(coupon, u);
                }
                long count = small.redisCount(coupon);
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
        assertThat(small.redisCount(coupon)).isLessThanOrEqualTo(3L);
        assertThat(small.redisUsersSize(coupon)).isEqualTo(small.redisCount(coupon));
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
