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

    /** u \in dbUsers */
    @TlaVariable("dbUsers")
    boolean existsByCouponIdAndMemberId(long couponId, String memberId);
}
