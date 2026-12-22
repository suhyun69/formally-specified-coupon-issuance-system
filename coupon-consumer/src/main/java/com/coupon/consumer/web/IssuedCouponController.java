package com.coupon.consumer.web;

import com.coupon.consumer.domain.Campaign;
import com.coupon.consumer.domain.CampaignRepository;
import com.coupon.consumer.domain.IssuedCouponRepository;
import com.coupon.consumer.domain.OutboxRepository;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/issued-coupons")
public class IssuedCouponController {

    private final IssuedCouponRepository repository;
    private final CampaignRepository campaignRepository;
    private final OutboxRepository outbox;

    public IssuedCouponController(IssuedCouponRepository repository, CampaignRepository campaignRepository,
                                  OutboxRepository outbox) {
        this.repository = repository;
        this.campaignRepository = campaignRepository;
        this.outbox = outbox;
    }

    /**
     * 명세 변수 dbCount 관찰용. 불변식 NoOverIssuance (dbCount <= Limit) 확인에 쓴다.
     * unpublishedEvents 는 명세 R10 의 outbox 크기다. 계속 0 이 아니면 발급 이벤트가 나가지 못하고 있다.
     * 캠페인이 없으면 dbLimit, campaignIssued 는 null 이다.
     */
    @GetMapping("/{couponId}/count")
    public IssuedCountResponse count(@PathVariable long couponId) {
        Campaign campaign = campaignRepository.findById(couponId).orElse(null);
        return new IssuedCountResponse(couponId, repository.countByCouponId(couponId),
                campaign == null ? null : campaign.getTotalLimit(),
                campaign == null ? null : campaign.getIssued(),
                outbox.countByCouponId(couponId));
    }

    /** 회원별 발급 수. 명세 변수 dbMemberCount[u] 이며 불변식 MemberLimit 확인에도 쓴다. */
    @GetMapping("/{couponId}/members/{memberId}/count")
    public MemberCountResponse memberCount(@PathVariable long couponId, @PathVariable String memberId) {
        Integer perMemberLimit = campaignRepository.findById(couponId).map(Campaign::getPerMemberLimit).orElse(null);
        return new MemberCountResponse(couponId, memberId,
                repository.countByCouponIdAndMemberId(couponId, memberId), perMemberLimit);
    }

    /**
     * coupon-api 가 재시도한 요청의 기존 결과를 찾는 엔드포인트 (R08). 발급되지 않았어도 200 이다.
     * 값에 어떤 문자가 와도 되도록 경로가 아니라 쿼리로 받는다. 유니크 인덱스로 찾는다.
     */
    @GetMapping("/{couponId}/issued")
    public IssuedResponse issued(@PathVariable long couponId, @RequestParam String memberId,
                                 @RequestParam String requestId) {
        return new IssuedResponse(
                repository.existsByCouponIdAndMemberIdAndRequestId(couponId, memberId, requestId));
    }

    public record IssuedResponse(boolean issued) {
    }

    public record IssuedCountResponse(long couponId, long dbCount, Long dbLimit, Long campaignIssued,
                                      long unpublishedEvents) {
    }

    public record MemberCountResponse(long couponId, String memberId, long issued, Integer perMemberLimit) {
    }
}
