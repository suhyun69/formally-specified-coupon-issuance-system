package com.coupon.common.tla;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 이 설정값/구성 요소가 명세(spec/R01_CouponIssuance.tla, spec/R02_PerMemberLimit.tla)의 어떤 상수(CONSTANTS)에 대응하는지 표시한다.
 * 설계 선택 상수(AtomicReserve 등)는 {@link #value()} 와 함께 코드가 택한 값을 {@link #modelValue()} 로 적는다.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.FIELD, ElementType.METHOD, ElementType.PARAMETER, ElementType.TYPE})
public @interface TlaConstant {

    /** 명세의 상수 이름. 예: "Limit" */
    String value();

    /** 이 구현이 해당하는 cfg 값. 값이 운영 설정으로 정해지는 상수는 비워 둔다. */
    String modelValue() default "";
}
