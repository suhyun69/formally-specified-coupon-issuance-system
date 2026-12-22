package com.coupon.member.service;

import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.member.domain.Member;
import com.coupon.member.domain.MemberRepository;
import java.util.Optional;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class MemberService {

    private final MemberRepository memberRepository;

    public MemberService(MemberRepository memberRepository) {
        this.memberRepository = memberRepository;
    }

    @Transactional
    public Member register(String memberId, String name, MemberGrade grade) {
        if (memberRepository.existsById(memberId)) {
            throw new DuplicateMemberException(memberId);
        }
        return memberRepository.save(new Member(memberId, name, grade));
    }

    /**
     * 명세 CheckMember(s) 의 판정 "req[s] \in Members" 와, 명세 R05 의 CheckEligibility(s) 가 쓰는 grade[req[s]] 를 답한다.
     * 호출하는 쪽은 coupon-api 의 MemberClient#checkMember 이다.
     *
     * @return 회원의 지금 등급. 회원이 아니면 비어 있다 (명세의 NoGrade)
     */
    @TlaAction("CheckMember")
    @Transactional(readOnly = true)
    public Optional<MemberGrade> findGrade(@TlaConstant("Users") String userId) {
        return memberRepository.findById(userId).map(Member::getGrade);
    }

    /** 명세 R05 의 ChangeGrade(u, g). 이미 자격을 확인한 요청의 결과는 바뀌지 않는다. */
    @TlaAction("ChangeGrade")
    @Transactional
    public Member changeGrade(String memberId, MemberGrade grade) {
        Member member = memberRepository.findById(memberId)
                .orElseThrow(() -> new MemberNotFoundException(memberId));
        member.changeGrade(grade);
        return member;
    }

    public static class MemberNotFoundException extends RuntimeException {
        public MemberNotFoundException(String memberId) {
            super("없는 회원입니다: " + memberId);
        }
    }

    public static class DuplicateMemberException extends RuntimeException {
        public DuplicateMemberException(String memberId) {
            super("이미 가입한 회원입니다: " + memberId);
        }
    }
}
