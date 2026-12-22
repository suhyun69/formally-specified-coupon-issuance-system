package com.coupon.member.web;

import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaAction;
import com.coupon.member.domain.Member;
import com.coupon.member.service.MemberService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.net.URI;
import java.util.Optional;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/members")
public class MemberController {

    private final MemberService memberService;

    public MemberController(MemberService memberService) {
        this.memberService = memberService;
    }

    @PostMapping
    public ResponseEntity<MemberResponse> register(@Valid @RequestBody RegisterRequest request) {
        Member member = memberService.register(request.memberId(), request.name(),
                request.grade() == null ? MemberGrade.BASIC : request.grade());
        return ResponseEntity.created(URI.create("/api/members/" + member.getMemberId()))
                .body(MemberResponse.of(member));
    }

    @PutMapping("/{memberId}/grade")
    public MemberResponse changeGrade(@PathVariable String memberId, @Valid @RequestBody GradeRequest request) {
        return MemberResponse.of(memberService.changeGrade(memberId, request.grade()));
    }

    /** 명세 CheckMember(s), CheckEligibility(s) 가 호출하는 엔드포인트. 회원이 아니어도 200 으로 member=false, grade=null 을 돌려준다. */
    @TlaAction("CheckMember")
    @GetMapping("/{userId}/membership")
    public MembershipResponse membership(@PathVariable String userId) {
        Optional<MemberGrade> grade = memberService.findGrade(userId);
        return new MembershipResponse(userId, grade.isPresent(), grade.orElse(null));
    }

    /** @param grade 생략하면 BASIC */
    public record RegisterRequest(
            @NotBlank @Size(max = 64) String memberId,
            @NotBlank @Size(max = 100) String name,
            MemberGrade grade) {
    }

    public record GradeRequest(@NotNull MemberGrade grade) {
    }

    public record MemberResponse(String memberId, String name, MemberGrade grade) {
        static MemberResponse of(Member member) {
            return new MemberResponse(member.getMemberId(), member.getName(), member.getGrade());
        }
    }

    public record MembershipResponse(String userId, boolean member, MemberGrade grade) {
    }
}
