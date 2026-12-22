package com.coupon.couponapi.reservation;

/**
 * reserve_atomic.lua 의 결과.
 *
 * @param slot 선점한 자리 (1..PerMemberLimit). 선점하지 못했으면 0 (명세의 NoSlot)
 */
public record Reservation(ReserveResult result, int slot) {

    public static final Reservation MEMBER_LIMIT = new Reservation(ReserveResult.MEMBER_LIMIT, 0);
    public static final Reservation SOLD_OUT = new Reservation(ReserveResult.SOLD_OUT, 0);

    public static Reservation ok(int slot) {
        return new Reservation(ReserveResult.OK, slot);
    }

    /** 양수 = 선점한 자리, 0 = 회원별 한도, -1 = 매진. */
    static Reservation fromCode(Long code) {
        if (code == null || code < -1) {
            throw new IllegalStateException("알 수 없는 reserve_atomic.lua 반환 값: " + code);
        }
        if (code == 0) {
            return MEMBER_LIMIT;
        }
        return code == -1 ? SOLD_OUT : ok(Math.toIntExact(code));
    }
}
