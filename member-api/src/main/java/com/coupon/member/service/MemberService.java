package com.coupon.member.service;

import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.member.domain.Member;
import com.coupon.member.domain.MemberRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class MemberService {

    private final MemberRepository memberRepository;

    public MemberService(MemberRepository memberRepository) {
        this.memberRepository = memberRepository;
    }

    @Transactional
    public Member register(String memberId, String name) {
        if (memberRepository.existsById(memberId)) {
            throw new DuplicateMemberException(memberId);
        }
        return memberRepository.save(new Member(memberId, name));
    }

    /**
     * 명세 CheckMember(s) 의 판정 "req[s] \in Members" 를 member-api 쪽에서 답한다.
     * 호출하는 쪽은 coupon-api 의 MemberClient#checkMember 이다.
     */
    @TlaAction("CheckMember")
    @Transactional(readOnly = true)
    public boolean isMember(@TlaConstant("Users") String userId) {
        return memberRepository.existsById(userId);
    }

    public static class DuplicateMemberException extends RuntimeException {
        public DuplicateMemberException(String memberId) {
            super("이미 가입한 회원입니다: " + memberId);
        }
    }
}
