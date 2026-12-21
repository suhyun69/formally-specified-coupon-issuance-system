package com.coupon.member.domain;

import com.coupon.common.tla.TlaConstant;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

/**
 * 명세의 Members 원소. member 테이블에 있는 사용자가 곧 "u \in Members" 인 사용자다.
 * 명세의 Users(요청을 보내는 사용자) 중 이 테이블에 없는 사용자는 CheckMember 에서 거절된다.
 */
@TlaConstant("Members")
@Entity
@Table(name = "member")
public class Member {

    /** 명세의 u. coupon-api 가 보내는 userId 와 같은 값이다. */
    @Id
    @Column(name = "member_id", length = 64)
    private String memberId;

    @Column(nullable = false, length = 100)
    private String name;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected Member() {
    }

    public Member(String memberId, String name) {
        this.memberId = memberId;
        this.name = name;
        this.createdAt = Instant.now();
    }

    public String getMemberId() {
        return memberId;
    }

    public String getName() {
        return name;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
