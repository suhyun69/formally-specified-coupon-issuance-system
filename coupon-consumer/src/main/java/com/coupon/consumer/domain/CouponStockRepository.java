package com.coupon.consumer.domain;

import com.coupon.common.tla.TlaConstant;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface CouponStockRepository extends JpaRepository<CouponStock, Long> {

    /**
     * 명세 ConsumeAndInsert 의 "DbLimitGuard /\ dbCount >= Limit" 판정.
     * 조건과 증가가 UPDATE 한 문장이라 DB 행 잠금 아래에서 원자적으로 실행된다.
     *
     * @return 1 이면 자리가 있어 issued 를 올림, 0 이면 한도에 닿음
     */
    @TlaConstant(value = "DbLimitGuard", modelValue = "TRUE")
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update CouponStock s set s.issued = s.issued + 1 "
            + "where s.couponId = :couponId and s.issued < s.issueLimit")
    int incrementIfAvailable(@Param("couponId") long couponId);
}
