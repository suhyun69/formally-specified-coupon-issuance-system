package com.coupon.consumer.domain;

import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaVariable;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.PostLoad;
import jakarta.persistence.PostPersist;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import org.springframework.data.domain.Persistable;

/**
 * DB 쪽 발급 한도. 명세의 DbLimitGuard = TRUE 를 구현한다.
 * 발급 INSERT 와 같은 트랜잭션에서 {@code issued < issue_limit} 조건으로 issued 를 1 올리고,
 * 조건이 거짓이면(0행 갱신) 트랜잭션을 롤백한다. Redis 가 데이터를 잃어도 DB 가 한도를 지킨다.
 *
 * <p>한도는 이 쿠폰의 첫 이벤트를 처리할 때 coupon.limit 설정값으로 한 번 정해지고, 그 뒤로는 이 행이 기준이다.
 */
@TlaConstant(value = "DbLimitGuard", modelValue = "TRUE")
@Entity
@Table(name = "coupon_stock")
public class CouponStock implements Persistable<Long> {

    @Id
    @Column(name = "coupon_id")
    private Long couponId;

    /** 명세의 Limit. */
    @TlaConstant("Limit")
    @Column(name = "issue_limit", nullable = false)
    private long issueLimit;

    /** 명세의 dbCount 를 DB 가 직접 세는 값. issued_coupon 의 행 수와 항상 같다. */
    @TlaVariable("dbCount")
    @Column(name = "issued", nullable = false)
    private long issued;

    @Transient
    private boolean isNew = true;

    protected CouponStock() {
    }

    public CouponStock(long couponId, long issueLimit) {
        this.couponId = couponId;
        this.issueLimit = issueLimit;
        this.issued = 0;
    }

    @Override
    public Long getId() {
        return couponId;
    }

    @Override
    public boolean isNew() {
        return isNew;
    }

    @PostLoad
    @PostPersist
    void markNotNew() {
        this.isNew = false;
    }

    public long getIssueLimit() {
        return issueLimit;
    }

    public long getIssued() {
        return issued;
    }
}
