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
 * (coupon_id, member_id, request_id) 유니크 제약은 Redis 가 데이터를 잃어 같은 요청이 다른 자리를 받아도
 * 한 장만 남긴다(R02.5 의 DbRequestGuard = TRUE).
 */
@TlaVariable("dbSlots")
@TlaConstant(value = "IdempotentConsumer", modelValue = "TRUE")
@Entity
@Table(name = "issued_coupon",
        uniqueConstraints = {
                @UniqueConstraint(name = IssuedCoupon.UNIQUE_COUPON_MEMBER_SLOT,
                        columnNames = {"coupon_id", "member_id", "slot"}),
                @UniqueConstraint(name = IssuedCoupon.UNIQUE_COUPON_MEMBER_REQUEST,
                        columnNames = {"coupon_id", "member_id", "request_id"})
        })
public class IssuedCoupon {

    @TlaConstant(value = "DbMemberGuard", modelValue = "TRUE")
    public static final String UNIQUE_COUPON_MEMBER_SLOT = "uk_issued_coupon_coupon_member_slot";

    @TlaConstant(value = "DbRequestGuard", modelValue = "TRUE")
    public static final String UNIQUE_COUPON_MEMBER_REQUEST = "uk_issued_coupon_coupon_member_request";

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

    /** 클라이언트가 붙인 요청 ID. */
    @Column(name = "request_id", nullable = false, length = 64)
    private String requestId;

    @Column(name = "issued_at", nullable = false)
    private Instant issuedAt;

    protected IssuedCoupon() {
    }

    public IssuedCoupon(long couponId, String memberId, int slot, String requestId) {
        this.couponId = couponId;
        this.memberId = memberId;
        this.slot = slot;
        this.requestId = requestId;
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

    public String getRequestId() {
        return requestId;
    }

    public Instant getIssuedAt() {
        return issuedAt;
    }
}
