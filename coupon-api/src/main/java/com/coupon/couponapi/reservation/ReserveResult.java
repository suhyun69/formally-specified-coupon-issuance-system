package com.coupon.couponapi.reservation;

/** 명세 ReserveAtomic(s) 의 갈래. 순서가 reserve_atomic.lua 의 반환 코드(0부터)와 같아야 한다. */
public enum ReserveResult {

    /** 새 자리를 선점. redisCount' = redisCount + 1 */
    OK,
    /** 같은 요청 ID 로 앞서 선점한 자리를 재사용 (R03). 앞선 요청이 이미 발행했을 수 있다 */
    REPLAYED,
    /** FreeSlots(u) = {}: 회원별 한도만큼 이미 선점함 */
    MEMBER_LIMIT,
    /** redisCount >= Limit */
    SOLD_OUT,
    /** ~eligible[s]: 대상 등급이 아니고, 같은 요청 ID 로 앞서 선점한 자리도 없음 (R05) */
    NOT_ELIGIBLE,
    /** now < OpensAt: 발급 기간 전이고, 같은 요청 ID 로 앞서 선점한 자리도 없음 (R06) */
    NOT_OPEN,
    /** now >= ClosesAt: 발급 기간이 끝났고, 같은 요청 ID 로 앞서 선점한 자리도 없음 (R06) */
    CLOSED,
    /** 캠페인 상태의 유효 시간이 지나 판정하지 못함. 다시 읽고 다시 시도한다 (R07) */
    LEASE_EXPIRED,
    /** 일시 중지된 캠페인이고, 같은 요청 ID 로 앞서 선점한 자리도 없음 (R07) */
    PAUSED,
    /** 종료한 캠페인이고, 같은 요청 ID 로 앞서 선점한 자리도 없음 (R07) */
    ENDED
}
