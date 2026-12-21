package com.coupon.common.event;

import com.coupon.common.tla.TlaVariable;

public final class CouponTopics {

    /** 명세의 topic: 선점에 성공한 회원의 발급 이벤트 로그. */
    @TlaVariable("topic")
    public static final String COUPON_ISSUED = "coupon-issued";

    /** 재시도를 모두 소진한 메시지가 가는 곳. 여기 간 메시지는 발급되지 않는다(덜 발급, 안전). */
    public static final String COUPON_ISSUED_DLT = COUPON_ISSUED + ".DLT";

    private CouponTopics() {
    }
}
