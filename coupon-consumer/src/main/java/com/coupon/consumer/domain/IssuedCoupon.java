package com.coupon.consumer.domain;

import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaVariable;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import java.time.Instant;

/**
 * 실제로 발급된 쿠폰 한 장. 명세의 dbSlots 원소이고, 행 수가 dbCount 다.
 * (coupon_id, member_id, slot) 유니크 제약이 재전달된 메시지를 막고(R01 의 IdempotentConsumer = TRUE),
 * 자리가 PerMemberLimit 개뿐이므로 회원별 한도도 지킨다(R02 의 DbMemberGuard = TRUE).
 */
@TlaVariable("dbSlots")
@TlaConstant(value = "IdempotentConsumer", modelValue = "TRUE")
@Entity
@Table(name = "issued_coupon",
        uniqueConstraints = @UniqueConstraint(name = IssuedCoupon.UNIQUE_COUPON_MEMBER_SLOT,
                columnNames = {"coupon_id", "member_id", "slot"}))
public class IssuedCoupon {

    @TlaConstant(value = "DbMemberGuard", modelValue = "TRUE")
    public static final String UNIQUE_COUPON_MEMBER_SLOT = "uk_issued_coupon_coupon_member_slot";

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "coupon_id", nullable = false)
    private long couponId;

    @Column(name = "member_id", nullable = false, length = 64)
    private String memberId;

    /** 회원의 몇 번째 자리인지 (1..PerMemberLimit). */
    @Column(name = "slot", nullable = false)
    private int slot;

    @Column(name = "issued_at", nullable = false)
    private Instant issuedAt;

    protected IssuedCoupon() {
    }

    public IssuedCoupon(long couponId, String memberId, int slot) {
        this.couponId = couponId;
        this.memberId = memberId;
        this.slot = slot;
        this.issuedAt = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public long getCouponId() {
        return couponId;
    }

    public String getMemberId() {
        return memberId;
    }

    public int getSlot() {
        return slot;
    }

    public Instant getIssuedAt() {
        return issuedAt;
    }
}
