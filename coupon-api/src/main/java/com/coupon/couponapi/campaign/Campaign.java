package com.coupon.couponapi.campaign;

import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaConstant;
import java.util.Set;

/**
 * 진행 중인 캠페인의 한도와 대상 등급. 시작한 뒤에는 바뀌지 않으므로 값이 고정이다 (명세의 상수).
 *
 * @param couponId       쿠폰 id. 캠페인 하나에 쿠폰이 한 종이므로 캠페인 id 이기도 하다
 * @param totalLimit     명세의 Limit
 * @param perMemberLimit 명세의 PerMemberLimit
 * @param eligibleGrades 명세 R05 의 EligibleGrades. 발급 대상 회원 등급
 */
public record Campaign(
        long couponId,
        @TlaConstant("Limit") long totalLimit,
        @TlaConstant("PerMemberLimit") int perMemberLimit,
        @TlaConstant("EligibleGrades") Set<MemberGrade> eligibleGrades) {

    public Campaign {
        eligibleGrades = Set.copyOf(eligibleGrades);
    }
}
