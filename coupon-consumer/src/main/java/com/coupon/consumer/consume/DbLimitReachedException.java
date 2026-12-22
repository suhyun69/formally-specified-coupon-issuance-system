package com.coupon.consumer.consume;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.tla.TlaConstant;

/** campaign.issued 가 총 한도에 닿아 INSERT 트랜잭션을 롤백할 때 던진다. */
@TlaConstant(value = "RollbackOnReject", modelValue = "TRUE")
public class DbLimitReachedException extends RuntimeException {

    public DbLimitReachedException(CouponIssuedEvent event) {
        super("DB 발급 한도에 닿아 발급하지 않습니다: " + event);
    }
}
