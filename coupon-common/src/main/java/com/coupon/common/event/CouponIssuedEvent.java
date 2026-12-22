package com.coupon.common.event;

import java.util.Objects;

/**
 * 명세의 topic 원소(Messages). 명세의 인스턴스 하나가 캠페인 하나이므로, 구현은 어느 캠페인인지 couponId 로 싣는다.
 *
 * @param couponId  쿠폰 id. 캠페인 하나에 쿠폰이 한 종이므로 캠페인 id 이기도 하다
 * @param userId    명세의 m.user
 * @param slot      명세의 m.slot. 회원의 몇 번째 자리인지 (1..PerMemberLimit). 재전달된 메시지는 자리가 같다
 * @param requestId 명세의 m.id (R02.5). 클라이언트가 붙인 요청 ID. 재시도한 요청은 이 값이 같다
 */
public record CouponIssuedEvent(long couponId, String userId, int slot, String requestId) {

    public CouponIssuedEvent {
        Objects.requireNonNull(userId, "userId");
        Objects.requireNonNull(requestId, "requestId");
        if (slot < 1) {
            throw new IllegalArgumentException("slot 은 1 이상이어야 합니다: " + slot);
        }
    }

    /** Kafka 레코드 키. 같은 쿠폰의 이벤트는 같은 파티션으로 가서 순서가 유지된다. */
    public String partitionKey() {
        return Long.toString(couponId);
    }
}
