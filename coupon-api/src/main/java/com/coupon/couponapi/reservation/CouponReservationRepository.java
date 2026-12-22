package com.coupon.couponapi.reservation;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaVariable;
import com.coupon.couponapi.campaign.Campaign;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Repository;

/**
 * 명세의 Redis 상태 redisCount, redisSlots, redisPending 과 그 위의 원자 연산.
 * 키에 {couponId} 해시 태그를 넣어 Redis Cluster 에서도 세 키가 같은 슬롯에 놓이게 한다
 * (Lua 스크립트는 한 슬롯의 키만 다룰 수 있다).
 */
@Repository
@TlaConstant(value = "AtomicReserve", modelValue = "TRUE")
public class CouponReservationRepository {

    @TlaConstant(value = "ReplayOutsidePeriod", modelValue = "TRUE")
    @SuppressWarnings("rawtypes")
    private static final RedisScript<List> RESERVE_ATOMIC =
            RedisScript.of(new ClassPathResource("scripts/reserve_atomic.lua"), List.class);
    private static final RedisScript<Long> PUBLISH_FAIL_COMPENSATE =
            RedisScript.of(new ClassPathResource("scripts/publish_fail_compensate.lua"), Long.class);
    private static final RedisScript<Long> SETTLE_PENDING =
            RedisScript.of(new ClassPathResource("scripts/settle_pending.lua"), Long.class);
    @SuppressWarnings("rawtypes")
    private static final RedisScript<List> CLAIM_PENDING =
            RedisScript.of(new ClassPathResource("scripts/claim_pending.lua"), List.class);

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

    /** 명세의 redisPending 키. 브로커 ack 를 아직 확인하지 못한 선점의 목록이다. */
    @TlaVariable("redisPending")
    public static String redisPendingKey(long couponId) {
        return "coupon:{" + couponId + "}:pending";
    }

    /**
     * 명세 ReserveAtomic(s). 같은 요청 ID 확인, 상태 확인, 기간 확인, 자격 확인, 회원별 한도 확인, 총 한도 확인, 증가, 미확인 목록 추가를 Lua 스크립트 하나로 원자 실행한다.
     * 기간은 Redis 시계로 확인하므로 서버끼리 시계가 달라도 되고, 확인한 뒤 선점하기 전에 종료 시각이 지나는 일이 없다 (R06).
     * 캠페인 상태는 유효 시간이 남았을 때만 믿는다. 지났으면 LEASE_EXPIRED 를 돌려주고 아무것도 바꾸지 않는다 (R07).
     * 기간 밖이거나 멈춘 캠페인이어도 같은 요청 ID 로 앞서 선점한 자리는 재사용한다.
     *
     * @param eligible 자격 판정 결과. false 면 새 자리는 선점하지 않고, 같은 요청 ID 로 앞서 선점한 자리만 재사용한다 (R05)
     */
    @TlaAction("ReserveAtomic")
    @TlaConstant(value = "ReplayByRequestId", modelValue = "TRUE")
    public Reservation reserveAtomic(@TlaConstant(value = "PeriodCheck", modelValue = "atReserve") Campaign campaign,
                                     String userId,
                                     @TlaConstant(value = "ReplayWhenStopped", modelValue = "TRUE") String requestId,
                                     @TlaConstant(value = "ReplayIneligible", modelValue = "TRUE") boolean eligible) {
        List<?> reply = redis.execute(RESERVE_ATOMIC,
                List.of(redisSlotsKey(campaign.couponId()), redisCountKey(campaign.couponId()),
                        redisPendingKey(campaign.couponId())),
                userId, Long.toString(campaign.totalLimit()), Integer.toString(campaign.perMemberLimit()),
                requestId, eligible ? "1" : "0",
                epochMillis(campaign.period().opensAt()), epochMillis(campaign.period().closesAt()),
                Long.toString(campaign.validUntil()), campaign.state().name());
        return Reservation.fromScript(reply);
    }

    /**
     * 명세 PublishFailCompensate(s) 의 Redis 부분. 재사용된 적이 없는 자리만 되돌린다.
     *
     * @return 되돌렸으면 true. false 면 다른 서버나 복구 작업이 재사용한 자리이거나 Redis 가 잃은 자리다
     */
    @TlaAction("PublishFailCompensate")
    @TlaConstant(value = "CompensateReplayed", modelValue = "FALSE")
    public boolean publishFailCompensate(long couponId, String userId, int slot, String requestId) {
        Long removed = redis.execute(PUBLISH_FAIL_COMPENSATE,
                List.of(redisSlotsKey(couponId), redisCountKey(couponId), redisPendingKey(couponId)),
                slotField(userId, slot), requestId);
        return removed != null && removed == 1L;
    }

    /**
     * 명세 SettleReservation(s), SettlePending(c). 브로커 ack 를 받은 선점을 미확인 목록에서 뺀다.
     * 반드시 ack 를 받은 뒤에 부른다(SettleAfterAck = TRUE). 먼저 빼면 발행 전에 죽었을 때 선점의 행방을 잃는다.
     */
    @TlaAction("SettlePending")
    @TlaConstant(value = "SettleAfterAck", modelValue = "TRUE")
    public void settlePending(CouponIssuedEvent event) {
        redis.execute(SETTLE_PENDING,
                List.of(redisSlotsKey(event.couponId()), redisPendingKey(event.couponId())),
                slotField(event.userId(), event.slot()), event.requestId());
    }

    /**
     * 명세 ClaimPending(c). 선점한 지 minAge 가 지난 미확인 선점을 하나 골라 replayed 로 표시한다.
     * 시각은 Redis 시계로 재므로 서버끼리 시계가 달라도 된다.
     *
     * @return 다시 발행할 메시지. 고를 것이 없으면 비어 있다
     */
    @TlaAction("ClaimPending")
    @TlaConstant(value = "MarkOnClaim", modelValue = "TRUE")
    public Optional<CouponIssuedEvent> claimPending(long couponId, Duration minAge) {
        List<?> reply = redis.execute(CLAIM_PENDING,
                List.of(redisSlotsKey(couponId), redisPendingKey(couponId)),
                Long.toString(minAge.toMillis()));
        if (reply == null || reply.isEmpty()) {
            return Optional.empty();
        }
        String field = (String) reply.get(0);
        int separator = field.indexOf(':');
        return Optional.of(new CouponIssuedEvent(couponId, field.substring(separator + 1),
                Integer.parseInt(field.substring(0, separator)), (String) reply.get(1)));
    }

    /** Cardinality(redisPending). */
    @TlaVariable("redisPending")
    public long redisPendingSize(long couponId) {
        Long size = redis.opsForZSet().size(redisPendingKey(couponId));
        return size == null ? 0L : size;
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

    /** 스크립트에 넘기는 시각. 제한이 없으면 빈 문자열이다. */
    private static String epochMillis(Instant instant) {
        return instant == null ? "" : Long.toString(instant.toEpochMilli());
    }

    /** redisSlots Hash 의 필드. slot 은 숫자뿐이라 userId 에 ':' 가 있어도 다른 필드와 겹치지 않는다. */
    private static String slotField(String userId, int slot) {
        return slot + ":" + userId;
    }
}
