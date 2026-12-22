package com.coupon.common.tla;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 이 메서드가 명세(spec/R01_CouponIssuance.tla, spec/R02_PerMemberLimit.tla)의 어떤 액션(Next 의 한 갈래)을 구현하는지 표시한다.
 * 이름은 명세의 액션 이름과 정확히 같아야 하며, 적합성 테스트가 이를 검사한다.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.METHOD, ElementType.TYPE})
public @interface TlaAction {

    /** 명세의 액션 이름. 예: "ReserveAtomic" */
    String value();
}
