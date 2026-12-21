package com.coupon.couponapi.publish;

/** Kafka 발행 한 번의 결과. 명세에서 pc[s] = "publish" 일 때 갈 수 있는 갈래에 대응한다. */
public enum PublishOutcome {

    /** 브로커 ack 수신 -> Publish(s) */
    ACKED,
    /** 브로커에 기록되지 않았음이 확실함 -> PublishFailCompensate(s) 또는 (앞선 불확실 시도가 있으면) PublishGiveUp(s) */
    DEFINITE_FAILURE,
    /** 기록 여부를 알 수 없음 -> PublishAmbiguousFailure(s) */
    AMBIGUOUS_FAILURE
}
