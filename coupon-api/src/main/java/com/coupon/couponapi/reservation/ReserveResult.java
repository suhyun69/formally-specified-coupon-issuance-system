package com.coupon.couponapi.reservation;

/** reserve_atomic.lua 의 반환 코드. */
public enum ReserveResult {

    /** SADD + INCR 수행: redisUsers' = redisUsers \cup {u}, redisCount' = redisCount + 1 */
    OK(0),
    /** u \in redisUsers */
    DUPLICATE(1),
    /** redisCount >= Limit */
    SOLD_OUT(2);

    private final long code;

    ReserveResult(long code) {
        this.code = code;
    }

    public static ReserveResult fromCode(Long code) {
        if (code != null) {
            for (ReserveResult result : values()) {
                if (result.code == code) {
                    return result;
                }
            }
        }
        throw new IllegalStateException("알 수 없는 reserve_atomic.lua 반환 값: " + code);
    }
}
