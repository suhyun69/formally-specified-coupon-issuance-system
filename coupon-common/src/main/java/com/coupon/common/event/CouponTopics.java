package com.coupon.common.event;

import com.coupon.common.tla.TlaVariable;

public final class CouponTopics {

    /**
     * 명세의 topic: 선점에 성공한 회원의 발급 요청 로그. DB 에 저장하기 전에 나가므로 발급되지 않을 수도 있다.
     * 발급됐다는 사실이 필요하면 {@link #COUPON_ISSUE_CONFIRMED} 를 읽어야 한다.
     */
    @TlaVariable("topic")
    public static final String COUPON_ISSUED = "coupon-issued";

    /** 재시도를 모두 소진한 메시지가 가는 곳. 여기 간 메시지는 발급되지 않는다(덜 발급, 안전). */
    public static final String COUPON_ISSUED_DLT = COUPON_ISSUED + ".DLT";

    /** 명세 R10 의 issuedEvents: 실제로 DB 에 저장된 쿠폰의 이벤트. 내용은 {@link CouponIssueConfirmedEvent} 다. */
    @TlaVariable("issuedEvents")
    public static final String COUPON_ISSUE_CONFIRMED = "coupon-issue-confirmed";

    private CouponTopics() {
    }
}
