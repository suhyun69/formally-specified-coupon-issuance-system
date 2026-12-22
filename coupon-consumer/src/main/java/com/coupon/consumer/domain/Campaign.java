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
import java.time.Instant;
import org.springframework.data.domain.Persistable;

/**
 * 캠페인 하나(쿠폰 한 종)의 한도와 발급 수. 명세의 인스턴스 하나에 해당하며, 두 한도의 유일한 원본이다.
 *
 * <p>시작하기 전에만 한도를 바꿀 수 있다. 시작한 뒤에는 바뀌지 않으므로 명세가 한도를 상수로 둘 수 있고,
 * coupon-api 가 한도를 캐시해도 된다.
 *
 * <p>명세의 DbLimitGuard = TRUE 도 이 행이 구현한다. 발급 INSERT 와 같은 트랜잭션에서
 * {@code issued < total_limit} 조건으로 issued 를 1 올리고, 조건이 거짓이면(0행 갱신) 롤백한다.
 */
@TlaConstant(value = "DbLimitGuard", modelValue = "TRUE")
@Entity
@Table(name = "campaign")
public class Campaign implements Persistable<Long> {

    @Id
    @Column(name = "coupon_id")
    private Long couponId;

    @Column(name = "name", nullable = false, length = 100)
    private String name;

    /** 명세의 Limit. */
    @TlaConstant("Limit")
    @Column(name = "total_limit", nullable = false)
    private long totalLimit;

    /** 명세의 PerMemberLimit. */
    @TlaConstant("PerMemberLimit")
    @Column(name = "per_member_limit", nullable = false)
    private int perMemberLimit;

    /** 명세의 dbCount 를 DB 가 직접 세는 값. issued_coupon 의 행 수와 항상 같다. */
    @TlaVariable("dbCount")
    @Column(name = "issued", nullable = false)
    private long issued;

    /** 시작한 시각. null 이면 아직 시작하지 않았다. */
    @Column(name = "started_at")
    private Instant startedAt;

    @Transient
    private boolean isNew = true;

    protected Campaign() {
    }

    public Campaign(long couponId, String name, long totalLimit, int perMemberLimit) {
        this.couponId = couponId;
        this.name = name;
        this.totalLimit = totalLimit;
        this.perMemberLimit = perMemberLimit;
        this.issued = 0;
    }

    @Override
    public Long getId() {
        return couponId;
    }

    /** id 를 직접 정하므로, 새 캠페인은 늘 INSERT 하게 해 이미 있는 id 를 덮어쓰지 않는다. */
    @Override
    public boolean isNew() {
        return isNew;
    }

    @PostLoad
    @PostPersist
    void markNotNew() {
        this.isNew = false;
    }

    public String getName() {
        return name;
    }

    public long getTotalLimit() {
        return totalLimit;
    }

    public int getPerMemberLimit() {
        return perMemberLimit;
    }

    public long getIssued() {
        return issued;
    }

    public boolean isStarted() {
        return startedAt != null;
    }
}
