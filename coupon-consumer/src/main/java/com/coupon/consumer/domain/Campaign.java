package com.coupon.consumer.domain;

import com.coupon.common.campaign.CampaignState;
import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaVariable;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.PostLoad;
import jakarta.persistence.PostPersist;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import java.time.Instant;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.data.domain.Persistable;

/**
 * 캠페인 하나(쿠폰 한 종)의 한도, 대상 등급, 발급 기간, 발급 수. 명세의 인스턴스 하나에 해당하며, 이 값들의 유일한 원본이다.
 *
 * <p>시작하기 전에만 한도, 대상 등급, 발급 기간을 바꿀 수 있다. 시작한 뒤에는 바뀌지 않으므로 명세가 상수로 둘 수 있고,
 * coupon-api 가 캐시해도 된다.
 * 상태만은 시작한 뒤에 바뀐다. coupon-api 는 정해진 시간 동안만 캐시한다 (CampaignStopper).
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

    /** 명세 R05 의 EligibleGrades. 쉼표로 이은 등급 이름. 이 열이 생기기 전의 캠페인은 null 이고 모든 등급이 대상이다. */
    @TlaConstant("EligibleGrades")
    @Column(name = "eligible_grades", length = 200)
    private String eligibleGrades;

    /** 명세 R06 의 OpensAt. null 이면 제한이 없다. */
    @TlaConstant("OpensAt")
    @Column(name = "opens_at")
    private Instant opensAt;

    /** 명세 R06 의 ClosesAt. 이 시각부터는 새로 발급하지 않는다. null 이면 제한이 없다. */
    @TlaConstant("ClosesAt")
    @Column(name = "closes_at")
    private Instant closesAt;

    /** 명세의 dbCount 를 DB 가 직접 세는 값. issued_coupon 의 행 수와 항상 같다. */
    @TlaVariable("dbCount")
    @Column(name = "issued", nullable = false)
    private long issued;

    /** 캠페인을 시작한 시각. 설정이 고정되고 요청을 받기 시작한다. 발급 기간과는 다르다. null 이면 아직 시작하지 않았다. */
    @Column(name = "started_at")
    private Instant startedAt;

    /** 명세 R07 의 campaignState. 시작한 캠페인에만 뜻이 있다. 이 열이 생기기 전의 캠페인은 null 이고 ACTIVE 로 본다. */
    @TlaVariable("campaignState")
    @Enumerated(EnumType.STRING)
    @Column(name = "state", length = 20)
    private CampaignState state;

    /** 명세 R07 의 stoppedAt. 마지막으로 진행을 멈춘 시각. 중지된 캠페인을 종료해도 바뀌지 않는다. */
    @TlaVariable("stoppedAt")
    @Column(name = "stopped_at")
    private Instant stoppedAt;

    @Transient
    private boolean isNew = true;

    protected Campaign() {
    }

    public Campaign(long couponId, String name, long totalLimit, int perMemberLimit,
                    Set<MemberGrade> eligibleGrades, IssuePeriod period) {
        this.couponId = couponId;
        this.name = name;
        this.totalLimit = totalLimit;
        this.perMemberLimit = perMemberLimit;
        this.eligibleGrades = toColumn(eligibleGrades);
        this.opensAt = period.opensAt();
        this.closesAt = period.closesAt();
        this.issued = 0;
        this.state = CampaignState.ACTIVE;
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

    public Set<MemberGrade> getEligibleGrades() {
        if (eligibleGrades == null) {
            return MemberGrade.ALL;
        }
        return Arrays.stream(eligibleGrades.split(",")).map(MemberGrade::valueOf)
                .collect(Collectors.toCollection(() -> EnumSet.noneOf(MemberGrade.class)));
    }

    /** eligible_grades 열에 넣는 값. 대상 등급이 없는 캠페인은 만들 수 없다. */
    public static String toColumn(Set<MemberGrade> grades) {
        if (grades.isEmpty()) {
            throw new IllegalArgumentException("대상 등급은 하나 이상이어야 합니다");
        }
        return grades.stream().sorted().map(MemberGrade::name).collect(Collectors.joining(","));
    }

    public IssuePeriod getPeriod() {
        return new IssuePeriod(opensAt, closesAt);
    }

    public long getIssued() {
        return issued;
    }

    public CampaignState getState() {
        return state == null ? CampaignState.ACTIVE : state;
    }

    public Instant getStoppedAt() {
        return stoppedAt;
    }

    public boolean isStarted() {
        return startedAt != null;
    }
}
