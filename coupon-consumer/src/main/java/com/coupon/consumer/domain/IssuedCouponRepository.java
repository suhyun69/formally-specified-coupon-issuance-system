package com.coupon.consumer.domain;

import com.coupon.common.tla.TlaVariable;
import org.springframework.data.jpa.repository.JpaRepository;

/**
 * 발급 테이블. 발급 기록을 지우거나 고치는 메서드는 두지 않는다 (명세의 IssuedMonotonic).
 */
public interface IssuedCouponRepository extends JpaRepository<IssuedCoupon, Long> {

    /** 명세의 dbCount (InitialIssued = 0). */
    @TlaVariable("dbCount")
    long countByCouponId(long couponId);

    /** 명세의 dbMemberCount[u]. */
    @TlaVariable("dbMemberCount")
    long countByCouponIdAndMemberId(long couponId, String memberId);

    /** m \in dbSlots */
    @TlaVariable("dbSlots")
    boolean existsByCouponIdAndMemberIdAndSlot(long couponId, String memberId, int slot);

    /** 같은 요청으로 이미 발급됐는가 (R02.5 의 DbRequestGuard). */
    @TlaVariable("dbSlots")
    boolean existsByCouponIdAndMemberIdAndRequestId(long couponId, String memberId, String requestId);
}
