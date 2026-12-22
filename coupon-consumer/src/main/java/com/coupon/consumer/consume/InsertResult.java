package com.coupon.consumer.consume;

/** 명세 ConsumeAndInsert 의 갈래. */
public enum InsertResult {

    /** 빈 자리로 옮겨 넣은 경우도 포함한다. dbSlots' = dbSlots \cup {m}, dbCount' = dbCount + 1 */
    INSERTED,
    /** 같은 요청의 쿠폰이 이미 dbSlots 에 있음: 유니크 제약 위반 -> 무시 (UNCHANGED dbVars) */
    DUPLICATE_IGNORED,
    /** DbLimitGuard /\ dbCount >= Limit: 한도 초과 -> 롤백 (UNCHANGED dbVars). Redis 와 DB 가 어긋났다는 신호다 */
    REJECTED_BY_DB_LIMIT,
    /**
     * 자리가 겹쳤고 회원의 빈 자리도 없음(FreeSlots(u) = {}): 회원별 한도 초과 -> 발급하지 않음 (UNCHANGED dbVars).
     * Redis 가 선점 기록을 잃어 한도보다 많은 요청을 통과시켰다는 신호다 (R09)
     */
    REJECTED_BY_MEMBER_LIMIT
}
