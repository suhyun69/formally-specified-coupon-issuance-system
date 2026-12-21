package com.coupon.consumer.consume;

/** 명세 ConsumeAndInsert 의 세 갈래. */
public enum InsertResult {

    /** dbUsers' = dbUsers \cup {u}, dbCount' = dbCount + 1 */
    INSERTED,
    /** u \in dbUsers: 유니크 제약 위반 -> 무시 (UNCHANGED dbVars) */
    DUPLICATE_IGNORED,
    /** DbLimitGuard /\ dbCount >= Limit: 한도 초과 -> 롤백 (UNCHANGED dbVars). Redis 와 DB 가 어긋났다는 신호다 */
    REJECTED_BY_DB_LIMIT
}
