package com.coupon.couponapi.campaign;

import com.coupon.common.campaign.CampaignState;
import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaConstant;
import java.util.Objects;
import java.util.Set;

/**
 * 시작한 캠페인. 한도, 대상 등급, 발급 기간은 시작한 뒤에 바뀌지 않는다 (명세의 상수).
 * 상태는 바뀔 수 있으므로 validUntil 까지만 유효하다. 이 둘이 명세 R07 의 lease[s] 다.
 *
 * @param couponId       쿠폰 id. 캠페인 하나에 쿠폰이 한 종이므로 캠페인 id 이기도 하다
 * @param totalLimit     명세의 Limit
 * @param perMemberLimit 명세의 PerMemberLimit
 * @param eligibleGrades 명세 R05 의 EligibleGrades. 발급 대상 회원 등급
 * @param period         명세 R06 의 OpensAt, ClosesAt. 신규 발급을 받는 기간
 * @param state          읽은 시점의 상태
 * @param validUntil     state 를 믿어도 되는 마지막 시각 (Redis 시계, ms, 포함하지 않음). 판정은 reserve_atomic.lua 가 한다
 */
public record Campaign(
        long couponId,
        @TlaConstant("Limit") long totalLimit,
        @TlaConstant("PerMemberLimit") int perMemberLimit,
        @TlaConstant("EligibleGrades") Set<MemberGrade> eligibleGrades,
        IssuePeriod period,
        CampaignState state,
        long validUntil) {

    public Campaign {
        eligibleGrades = Set.copyOf(eligibleGrades);
        Objects.requireNonNull(period, "period");
        Objects.requireNonNull(state, "state");
    }
}
