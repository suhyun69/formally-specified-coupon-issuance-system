package com.coupon.common.campaign;

import com.coupon.common.tla.TlaConstant;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * 캠페인의 발급 기간 [opensAt, closesAt). 명세 R06 의 OpensAt, ClosesAt. 종료 시각은 포함하지 않는다.
 * 기간 안인지는 Redis 시계로만 판정하므로(reserve_atomic.lua) 여기에는 판정 메서드를 두지 않는다.
 *
 * @param opensAt  발급을 시작하는 시각. null 이면 제한이 없다. 1ms 단위로 자른다
 * @param closesAt 발급을 마치는 시각. null 이면 제한이 없다. 1ms 단위로 자른다
 */
public record IssuePeriod(
        @TlaConstant("OpensAt") Instant opensAt,
        @TlaConstant("ClosesAt") Instant closesAt) {

    /** 기간 제한이 없음. */
    public static final IssuePeriod ALWAYS = new IssuePeriod(null, null);

    public IssuePeriod {
        opensAt = opensAt == null ? null : opensAt.truncatedTo(ChronoUnit.MILLIS);
        closesAt = closesAt == null ? null : closesAt.truncatedTo(ChronoUnit.MILLIS);
        if (opensAt != null && closesAt != null && !opensAt.isBefore(closesAt)) {
            throw new IllegalArgumentException("발급 종료 시각은 시작 시각보다 늦어야 합니다: " + opensAt + " ~ " + closesAt);
        }
    }
}
