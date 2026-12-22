package com.coupon.couponapi;

import com.coupon.common.tla.conformance.TlaConformance;
import com.coupon.common.tla.conformance.TlaMapping;
import com.coupon.common.tla.conformance.TlaSpec;
import org.junit.jupiter.api.Test;

/** coupon-api 코드의 TLA+ 어노테이션이 spec/R01_CouponIssuance.tla 와 일치하는지 검사한다. */
class CouponApiSpecConformanceTest {

    @Test
    void coupon_api_는_명세와_이름이_일치한다() {
        TlaConformance.scan().assertConforms(TlaSpec.load(),
                TlaMapping.COUPON_API_ACTIONS,
                TlaConformance.union(TlaMapping.COUPON_API_VARIABLES, TlaMapping.COMMON_VARIABLES),
                TlaMapping.COUPON_API_CONSTANTS,
                TlaMapping.COUPON_API_INVARIANTS);
    }
}
