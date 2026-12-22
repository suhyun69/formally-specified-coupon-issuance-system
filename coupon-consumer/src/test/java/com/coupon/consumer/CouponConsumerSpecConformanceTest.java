package com.coupon.consumer;

import com.coupon.common.tla.conformance.TlaConformance;
import com.coupon.common.tla.conformance.TlaMapping;
import com.coupon.common.tla.conformance.TlaSpec;
import org.junit.jupiter.api.Test;

/** coupon-consumer 코드의 TLA+ 어노테이션이 spec/R01_CouponIssuance.tla 와 일치하는지 검사한다. */
class CouponConsumerSpecConformanceTest {

    @Test
    void coupon_consumer_는_명세와_이름이_일치한다() {
        TlaConformance.scan().assertConforms(TlaSpec.load(),
                TlaMapping.COUPON_CONSUMER_ACTIONS,
                TlaConformance.union(TlaMapping.COUPON_CONSUMER_VARIABLES, TlaMapping.COMMON_VARIABLES),
                TlaMapping.COUPON_CONSUMER_CONSTANTS,
                TlaMapping.COUPON_CONSUMER_INVARIANTS);
    }
}
