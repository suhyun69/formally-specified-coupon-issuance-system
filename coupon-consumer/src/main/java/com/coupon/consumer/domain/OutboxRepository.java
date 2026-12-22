package com.coupon.consumer.domain;

import jakarta.persistence.LockModeType;
import jakarta.persistence.QueryHint;
import java.util.Collection;
import java.util.List;
import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.jpa.repository.QueryHints;
import org.springframework.data.repository.query.Param;

public interface OutboxRepository extends JpaRepository<OutboxEntry, Long> {

    /**
     * 발행할 이벤트를 오래된 것부터 잠그고 읽는다. 다른 릴레이가 잠근 행은 건너뛴다(SKIP LOCKED, -2).
     * 잠금은 중복 발행을 줄일 뿐이다. 잠금이 없어도 발급 내역과 이벤트는 어긋나지 않는다 (명세 R10).
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @QueryHints(@QueryHint(name = "jakarta.persistence.lock.timeout", value = "-2"))
    @Query("select o from OutboxEntry o order by o.issuedCouponId")
    List<OutboxEntry> lockNext(Limit limit);

    @Modifying
    @Query("delete from OutboxEntry o where o.issuedCouponId in :ids")
    int deleteByIds(@Param("ids") Collection<Long> ids);

    /** 이 쿠폰의 이벤트 중 아직 발행을 확인하지 못한 수. */
    @Query("select count(o) from OutboxEntry o join IssuedCoupon c on c.id = o.issuedCouponId "
            + "where c.couponId = :couponId")
    long countByCouponId(@Param("couponId") long couponId);
}
