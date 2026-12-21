package com.coupon.consumer.consume;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.consumer.domain.IssuedCoupon;
import com.coupon.consumer.domain.IssuedCouponRepository;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** INSERT 한 건을 자기 트랜잭션에서 실행해, 유니크 제약 위반을 호출한 쪽에서 잡을 수 있게 한다. */
@Component
public class IssuedCouponWriter {

    private final IssuedCouponRepository repository;

    public IssuedCouponWriter(IssuedCouponRepository repository) {
        this.repository = repository;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void insert(CouponIssuedEvent event) {
        repository.saveAndFlush(new IssuedCoupon(event.couponId(), event.userId()));
    }
}
