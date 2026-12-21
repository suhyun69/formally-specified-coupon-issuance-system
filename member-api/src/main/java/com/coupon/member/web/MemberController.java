package com.coupon.member.web;

import com.coupon.common.tla.TlaAction;
import com.coupon.member.domain.Member;
import com.coupon.member.service.MemberService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.net.URI;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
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
        Member member = memberService.register(request.memberId(), request.name());
        return ResponseEntity.created(URI.create("/api/members/" + member.getMemberId()))
                .body(new MemberResponse(member.getMemberId(), member.getName()));
    }

    /** 명세 CheckMember(s) 가 호출하는 엔드포인트. 회원이 아니어도 200 으로 member=false 를 돌려준다. */
    @TlaAction("CheckMember")
    @GetMapping("/{userId}/membership")
    public MembershipResponse membership(@PathVariable String userId) {
        return new MembershipResponse(userId, memberService.isMember(userId));
    }

    public record RegisterRequest(
            @NotBlank @Size(max = 64) String memberId,
            @NotBlank @Size(max = 100) String name) {
    }

    public record MemberResponse(String memberId, String name) {
    }

    public record MembershipResponse(String userId, boolean member) {
    }
}
