package com.coupon.common.tla;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 이 테스트/검사가 기준 모델(spec/R01_CouponIssuance.cfg, spec/R02_PerMemberLimit.cfg)의 어떤 불변식(INVARIANTS)·성질(PROPERTIES)을 확인하는지 표시한다.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.METHOD, ElementType.TYPE})
public @interface TlaInvariant {

    /** 명세의 불변식 이름. 예: "NoOverIssuance" */
    String[] value();
}
