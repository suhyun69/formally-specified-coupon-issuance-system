package com.coupon.consumer.consume;

/** 명세 ConsumeAndInsert 의 두 갈래. */
public enum InsertResult {

    /** dbUsers' = dbUsers \cup {u}, dbCount' = dbCount + 1 */
    INSERTED,
    /** u \in dbUsers: 유니크 제약 위반 -> 무시 (UNCHANGED dbVars) */
    DUPLICATE_IGNORED
}
