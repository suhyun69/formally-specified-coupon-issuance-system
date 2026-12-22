package com.coupon.member;

import com.coupon.common.tla.conformance.TlaConformance;
import com.coupon.common.tla.conformance.TlaMapping;
import com.coupon.common.tla.conformance.TlaSpec;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** member-api 코드의 TLA+ 어노테이션이 spec/R01_CouponIssuance.tla 와 일치하는지 검사한다. */
class MemberSpecConformanceTest {

    @Test
    void member_api_는_명세와_이름이_일치한다() {
        TlaConformance.scan().assertConforms(TlaSpec.load(),
                TlaMapping.MEMBER_API_ACTIONS,
                Set.of(),
                TlaMapping.MEMBER_API_CONSTANTS,
                TlaMapping.MEMBER_API_INVARIANTS);
    }
}
