package com.coupon.couponapi.issue;

import com.coupon.common.tla.TlaVariable;

/**
 * 명세 변수 pc[s] 의 값 (PCs). 명세 문자열과 1:1 로 대응한다.
 * 명세의 "write" 는 잘못된 설계(ReadStock/WriteStock) 전용이라 구현에는 없다.
 */
@TlaVariable("pc")
public enum Phase {

    IDLE("idle"),
    CHECK_MEMBER("checkMember"),
    RESERVE("reserve"),
    PUBLISH("publish"),
    /** 브로커 ack 를 받았고, 미확인 목록에서 뺄 차례 (R04.5) */
    SETTLE("settle");

    private final String tlaValue;

    Phase(String tlaValue) {
        this.tlaValue = tlaValue;
    }

    /** 명세에서 쓰는 문자열 값. */
    public String tlaValue() {
        return tlaValue;
    }
}
