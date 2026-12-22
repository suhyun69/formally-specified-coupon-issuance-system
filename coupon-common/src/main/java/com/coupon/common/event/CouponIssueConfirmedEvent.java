package com.coupon.common.event;

import java.time.Instant;
import java.util.Objects;

/**
 * 쿠폰이 실제로 발급됐다는 이벤트 (R10). DB 에 저장된 쿠폰에서 만들므로 발급 내역과 내용이 같다.
 * 같은 이벤트가 두 번 이상 올 수 있다. 받는 쪽은 eventId 로 중복을 걸러야 한다.
 *
 * @param eventId   이벤트 ID. issued_coupon 의 id 이므로 쿠폰마다 하나다
 * @param couponId  쿠폰(캠페인) id
 * @param userId    발급받은 회원
 * @param slot      실제로 저장된 자리. 발급 요청의 자리와 다를 수 있다 (R09)
 * @param requestId 클라이언트가 붙인 요청 ID
 * @param issuedAt  DB 에 저장된 발급 시각
 */
public record CouponIssueConfirmedEvent(long eventId, long couponId, String userId, int slot, String requestId,
                                        Instant issuedAt) {

    public CouponIssueConfirmedEvent {
        Objects.requireNonNull(userId, "userId");
        Objects.requireNonNull(requestId, "requestId");
        Objects.requireNonNull(issuedAt, "issuedAt");
    }

    /** Kafka 레코드 키. 회원마다 파티션이 정해진다. */
    public String partitionKey() {
        return couponId + ":" + userId;
    }
}
