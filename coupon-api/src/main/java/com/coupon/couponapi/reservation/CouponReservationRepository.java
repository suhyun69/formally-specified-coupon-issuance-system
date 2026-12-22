package com.coupon.couponapi.reservation;

import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaVariable;
import com.coupon.couponapi.campaign.Campaign;
import java.util.List;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Repository;

/**
 * 명세의 Redis 상태 redisCount, redisSlots 와 그 위의 원자 연산.
 * 키에 {couponId} 해시 태그를 넣어 Redis Cluster 에서도 두 키가 같은 슬롯에 놓이게 한다
 * (Lua 스크립트는 한 슬롯의 키만 다룰 수 있다).
 */
@Repository
@TlaConstant(value = "AtomicReserve", modelValue = "TRUE")
public class CouponReservationRepository {

    @SuppressWarnings("rawtypes")
    private static final RedisScript<List> RESERVE_ATOMIC =
            RedisScript.of(new ClassPathResource("scripts/reserve_atomic.lua"), List.class);
    private static final RedisScript<Long> PUBLISH_FAIL_COMPENSATE =
            RedisScript.of(new ClassPathResource("scripts/publish_fail_compensate.lua"), Long.class);

    private final StringRedisTemplate redis;

    public CouponReservationRepository(StringRedisTemplate redis) {
        this.redis = redis;
    }

    /** 명세의 redisCount 키. */
    @TlaVariable("redisCount")
    public static String redisCountKey(long couponId) {
        return "coupon:{" + couponId + "}:count";
    }

    /** 명세의 redisSlots 키. */
    @TlaVariable("redisSlots")
    public static String redisSlotsKey(long couponId) {
        return "coupon:{" + couponId + "}:slots";
    }

    /** 명세 ReserveAtomic(s). 같은 요청 ID 확인, 회원별 한도 확인, 총 한도 확인, 증가를 Lua 스크립트 하나로 원자 실행한다. */
    @TlaAction("ReserveAtomic")
    @TlaConstant(value = "ReplayByRequestId", modelValue = "TRUE")
    public Reservation reserveAtomic(Campaign campaign, String userId, String requestId) {
        List<?> reply = redis.execute(RESERVE_ATOMIC,
                List.of(redisSlotsKey(campaign.couponId()), redisCountKey(campaign.couponId())),
                userId, Long.toString(campaign.totalLimit()), Integer.toString(campaign.perMemberLimit()),
                requestId);
        return Reservation.fromScript(reply);
    }

    /**
     * 명세 PublishFailCompensate(s) 의 Redis 부분. 재사용된 적이 없는 자리만 되돌린다.
     *
     * @return 되돌렸으면 true. false 면 다른 서버가 재사용한 자리이거나 Redis 가 잃은 자리다
     */
    @TlaAction("PublishFailCompensate")
    @TlaConstant(value = "CompensateReplayed", modelValue = "FALSE")
    public boolean publishFailCompensate(long couponId, String userId, int slot, String requestId) {
        Long removed = redis.execute(PUBLISH_FAIL_COMPENSATE,
                List.of(redisSlotsKey(couponId), redisCountKey(couponId)),
                slotField(userId, slot), requestId);
        return removed != null && removed == 1L;
    }

    /** 명세의 redisCount 값. */
    @TlaVariable("redisCount")
    public long redisCount(long couponId) {
        String value = redis.opsForValue().get(redisCountKey(couponId));
        return value == null ? 0L : Long.parseLong(value);
    }

    /** Cardinality(redisSlots). */
    @TlaVariable("redisSlots")
    public long redisSlotsSize(long couponId) {
        Long size = redis.opsForHash().size(redisSlotsKey(couponId));
        return size == null ? 0L : size;
    }

    /** 회원의 이 자리가 선점돼 있는지. */
    public boolean isReserved(long couponId, String userId, int slot) {
        return Boolean.TRUE.equals(redis.opsForHash().hasKey(redisSlotsKey(couponId), slotField(userId, slot)));
    }

    /** redisSlots Hash 의 필드. slot 은 숫자뿐이라 userId 에 ':' 가 있어도 다른 필드와 겹치지 않는다. */
    private static String slotField(String userId, int slot) {
        return slot + ":" + userId;
    }
}
