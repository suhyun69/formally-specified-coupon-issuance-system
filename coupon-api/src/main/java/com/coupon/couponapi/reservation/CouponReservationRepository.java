package com.coupon.couponapi.reservation;

import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaVariable;
import com.coupon.couponapi.config.CouponProperties;
import java.util.List;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Repository;

/**
 * 명세의 Redis 상태 redisCount, redisUsers 와 그 위의 원자 연산.
 * 키에 {couponId} 해시 태그를 넣어 Redis Cluster 에서도 두 키가 같은 슬롯에 놓이게 한다
 * (Lua 스크립트는 한 슬롯의 키만 다룰 수 있다).
 */
@Repository
@TlaConstant(value = "AtomicReserve", modelValue = "TRUE")
public class CouponReservationRepository {

    private static final RedisScript<Long> RESERVE_ATOMIC =
            RedisScript.of(new ClassPathResource("scripts/reserve_atomic.lua"), Long.class);
    private static final RedisScript<Long> PUBLISH_FAIL_COMPENSATE =
            RedisScript.of(new ClassPathResource("scripts/publish_fail_compensate.lua"), Long.class);

    private final StringRedisTemplate redis;
    private final long limit;

    @Autowired
    public CouponReservationRepository(StringRedisTemplate redis, CouponProperties properties) {
        this(redis, properties.limit());
    }

    public CouponReservationRepository(StringRedisTemplate redis, @TlaConstant("Limit") long limit) {
        this.redis = redis;
        this.limit = limit;
    }

    /** 명세의 redisCount 키. */
    @TlaVariable("redisCount")
    public static String redisCountKey(long couponId) {
        return "coupon:{" + couponId + "}:count";
    }

    /** 명세의 redisUsers 키. */
    @TlaVariable("redisUsers")
    public static String redisUsersKey(long couponId) {
        return "coupon:{" + couponId + "}:users";
    }

    /** 명세 ReserveAtomic(s). 중복 확인, 한도 확인, 증가를 Lua 스크립트 하나로 원자 실행한다. */
    @TlaAction("ReserveAtomic")
    public ReserveResult reserveAtomic(long couponId, String userId) {
        Long code = redis.execute(RESERVE_ATOMIC,
                List.of(redisUsersKey(couponId), redisCountKey(couponId)),
                userId, Long.toString(limit));
        return ReserveResult.fromCode(code);
    }

    /** 명세 PublishFailCompensate(s) 의 Redis 부분. 보상했으면 true. */
    @TlaAction("PublishFailCompensate")
    public boolean publishFailCompensate(long couponId, String userId) {
        Long removed = redis.execute(PUBLISH_FAIL_COMPENSATE,
                List.of(redisUsersKey(couponId), redisCountKey(couponId)),
                userId);
        return removed != null && removed == 1L;
    }

    /** 명세의 redisCount 값. */
    @TlaVariable("redisCount")
    public long redisCount(long couponId) {
        String value = redis.opsForValue().get(redisCountKey(couponId));
        return value == null ? 0L : Long.parseLong(value);
    }

    /** Cardinality(redisUsers). */
    @TlaVariable("redisUsers")
    public long redisUsersSize(long couponId) {
        Long size = redis.opsForSet().size(redisUsersKey(couponId));
        return size == null ? 0L : size;
    }

    /** u \in redisUsers. */
    public boolean isReserved(long couponId, String userId) {
        return Boolean.TRUE.equals(redis.opsForSet().isMember(redisUsersKey(couponId), userId));
    }

    public long limit() {
        return limit;
    }
}
