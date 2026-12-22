package com.coupon.couponapi.reservation;

/** 명세 ReserveAtomic(s) 의 세 갈래. */
public enum ReserveResult {

    /** redisSlots' = redisSlots \cup {m}, redisCount' = redisCount + 1 */
    OK,
    /** FreeSlots(u) = {}: 회원별 한도만큼 이미 선점함 */
    MEMBER_LIMIT,
    /** redisCount >= Limit */
    SOLD_OUT
}
