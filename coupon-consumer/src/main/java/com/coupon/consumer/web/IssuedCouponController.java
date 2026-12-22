package com.coupon.consumer.web;

import com.coupon.consumer.domain.Campaign;
import com.coupon.consumer.domain.CampaignRepository;
import com.coupon.consumer.domain.IssuedCouponRepository;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/issued-coupons")
public class IssuedCouponController {

    private final IssuedCouponRepository repository;
    private final CampaignRepository campaignRepository;

    public IssuedCouponController(IssuedCouponRepository repository, CampaignRepository campaignRepository) {
        this.repository = repository;
        this.campaignRepository = campaignRepository;
    }

    /**
     * 명세 변수 dbCount 관찰용. 불변식 NoOverIssuance (dbCount <= Limit) 확인에 쓴다.
     * 캠페인이 없으면 dbLimit, campaignIssued 는 null 이다.
     */
    @GetMapping("/{couponId}/count")
    public IssuedCountResponse count(@PathVariable long couponId) {
        Campaign campaign = campaignRepository.findById(couponId).orElse(null);
        return new IssuedCountResponse(couponId, repository.countByCouponId(couponId),
                campaign == null ? null : campaign.getTotalLimit(),
                campaign == null ? null : campaign.getIssued());
    }

    /** 회원별 발급 수. 명세 변수 dbMemberCount[u] 이며 불변식 MemberLimit 확인에도 쓴다. */
    @GetMapping("/{couponId}/members/{memberId}/count")
    public MemberCountResponse memberCount(@PathVariable long couponId, @PathVariable String memberId) {
        Integer perMemberLimit = campaignRepository.findById(couponId).map(Campaign::getPerMemberLimit).orElse(null);
        return new MemberCountResponse(couponId, memberId,
                repository.countByCouponIdAndMemberId(couponId, memberId), perMemberLimit);
    }

    public record IssuedCountResponse(long couponId, long dbCount, Long dbLimit, Long campaignIssued) {
    }

    public record MemberCountResponse(long couponId, String memberId, long issued, Integer perMemberLimit) {
    }
}
