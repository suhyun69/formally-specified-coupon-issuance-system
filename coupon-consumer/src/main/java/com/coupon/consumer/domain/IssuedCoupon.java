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
 * 실제로 발급된 쿠폰 한 장. 명세의 dbUsers 원소이고, 행 수가 dbCount 다.
 * (coupon_id, member_id) 유니크 제약이 명세의 IdempotentConsumer = TRUE 를 보장한다.
 */
@TlaVariable("dbUsers")
@TlaConstant(value = "IdempotentConsumer", modelValue = "TRUE")
@Entity
@Table(name = "issued_coupon",
        uniqueConstraints = @UniqueConstraint(name = IssuedCoupon.UNIQUE_COUPON_MEMBER,
                columnNames = {"coupon_id", "member_id"}))
public class IssuedCoupon {

    public static final String UNIQUE_COUPON_MEMBER = "uk_issued_coupon_coupon_member";

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "coupon_id", nullable = false)
    private long couponId;

    @Column(name = "member_id", nullable = false, length = 64)
    private String memberId;

    @Column(name = "issued_at", nullable = false)
    private Instant issuedAt;

    protected IssuedCoupon() {
    }

    public IssuedCoupon(long couponId, String memberId) {
        this.couponId = couponId;
        this.memberId = memberId;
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

    public Instant getIssuedAt() {
        return issuedAt;
    }
}
