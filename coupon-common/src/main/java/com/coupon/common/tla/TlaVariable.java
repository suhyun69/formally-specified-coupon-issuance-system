package com.coupon.common.tla;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 이 필드/메서드/파라미터/타입이 명세(spec/R01_CouponIssuance.tla, spec/R02_PerMemberLimit.tla)의 어떤 상태 변수(VARIABLES)에 대응하는지 표시한다.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.FIELD, ElementType.METHOD, ElementType.PARAMETER, ElementType.TYPE})
public @interface TlaVariable {

    /** 명세의 변수 이름. 예: "redisCount" */
    String value();
}
