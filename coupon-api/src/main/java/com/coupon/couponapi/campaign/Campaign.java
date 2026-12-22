package com.coupon.couponapi.campaign;

import com.coupon.common.tla.TlaConstant;

/**
 * 진행 중인 캠페인의 한도. 시작한 캠페인의 한도는 바뀌지 않으므로 값이 고정이다 (명세의 상수).
 *
 * @param couponId       쿠폰 id. 캠페인 하나에 쿠폰이 한 종이므로 캠페인 id 이기도 하다
 * @param totalLimit     명세의 Limit
 * @param perMemberLimit 명세의 PerMemberLimit
 */
public record Campaign(
        long couponId,
        @TlaConstant("Limit") long totalLimit,
        @TlaConstant("PerMemberLimit") int perMemberLimit) {
}
