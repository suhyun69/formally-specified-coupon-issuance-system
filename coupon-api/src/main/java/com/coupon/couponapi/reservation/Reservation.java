package com.coupon.couponapi.reservation;

import java.util.List;

/**
 * reserve_atomic.lua 의 결과.
 *
 * @param slot 선점했거나 재사용한 자리 (1..PerMemberLimit). 선점하지 못했으면 0 (명세의 NoSlot)
 */
public record Reservation(ReserveResult result, int slot) {

    public static final Reservation MEMBER_LIMIT = new Reservation(ReserveResult.MEMBER_LIMIT, 0);
    public static final Reservation SOLD_OUT = new Reservation(ReserveResult.SOLD_OUT, 0);
    public static final Reservation NOT_ELIGIBLE = new Reservation(ReserveResult.NOT_ELIGIBLE, 0);
    public static final Reservation NOT_OPEN = new Reservation(ReserveResult.NOT_OPEN, 0);
    public static final Reservation CLOSED = new Reservation(ReserveResult.CLOSED, 0);
    public static final Reservation LEASE_EXPIRED = new Reservation(ReserveResult.LEASE_EXPIRED, 0);
    public static final Reservation PAUSED = new Reservation(ReserveResult.PAUSED, 0);
    public static final Reservation ENDED = new Reservation(ReserveResult.ENDED, 0);

    public static Reservation ok(int slot) {
        return new Reservation(ReserveResult.OK, slot);
    }

    public static Reservation replayed(int slot) {
        return new Reservation(ReserveResult.REPLAYED, slot);
    }

    /** 스크립트의 반환 값 {코드, slot}. 코드는 ReserveResult 의 순서와 같다. */
    static Reservation fromScript(List<?> reply) {
        if (reply == null || reply.size() != 2
                || !(reply.get(0) instanceof Long code) || !(reply.get(1) instanceof Long slot)
                || code < 0 || code >= ReserveResult.values().length) {
            throw new IllegalStateException("알 수 없는 reserve_atomic.lua 반환 값: " + reply);
        }
        return new Reservation(ReserveResult.values()[code.intValue()], slot.intValue());
    }
}
