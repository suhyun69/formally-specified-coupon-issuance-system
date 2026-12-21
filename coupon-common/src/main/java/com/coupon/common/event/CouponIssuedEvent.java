package com.coupon.common.event;

import java.util.Objects;

/**
 * 명세의 topic 원소. 명세는 쿠폰 하나를 다루므로 원소가 회원 id(u) 뿐이지만,
 * 구현은 쿠폰 여러 종을 다루므로 couponId 를 함께 싣는다. 쿠폰마다 명세의 인스턴스가 하나씩 있다고 보면 된다.
 *
 * @param couponId 쿠폰 id
 * @param userId   명세의 u (topic[i])
 */
public record CouponIssuedEvent(long couponId, String userId) {

    public CouponIssuedEvent {
        Objects.requireNonNull(userId, "userId");
    }

    /** Kafka 레코드 키. 같은 쿠폰의 이벤트는 같은 파티션으로 가서 순서가 유지된다. */
    public String partitionKey() {
        return Long.toString(couponId);
    }
}
