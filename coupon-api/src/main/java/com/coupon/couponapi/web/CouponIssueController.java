package com.coupon.couponapi.web;

import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.couponapi.campaign.Campaign;
import com.coupon.couponapi.campaign.CampaignClient;
import com.coupon.couponapi.issue.CouponIssueService;
import com.coupon.couponapi.issue.IssueResult;
import com.coupon.couponapi.reservation.CouponReservationRepository;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/coupons/{couponId}")
public class CouponIssueController {

    private final CampaignClient campaignClient;
    private final CouponIssueService issueService;
    private final CouponReservationRepository reservations;

    public CouponIssueController(CampaignClient campaignClient, CouponIssueService issueService,
                                 CouponReservationRepository reservations) {
        this.campaignClient = campaignClient;
        this.issueService = issueService;
        this.reservations = reservations;
    }

    /**
     * 명세 Request(s, u, id): 사용자 u 의 발급 요청이 서버 s 에 도착.
     * 새로 한 장을 요청할 때마다 새 requestId 를, 응답을 못 받아 재시도할 때는 같은 requestId 를 보낸다.
     */
    @TlaAction("Request")
    @PostMapping("/issue")
    public ResponseEntity<IssueResponse> request(@PathVariable long couponId,
                                                 @Valid @RequestBody IssueRequest request) {
        IssueResult result = issueService.issue(couponId, request.userId(), request.requestId());
        return ResponseEntity.status(result.status())
                .body(new IssueResponse(couponId, request.userId(), request.requestId(), result));
    }

    /** 명세 변수 redisCount, redisSlots, redisPending 관찰용. redisPending 이 계속 0 이 아니면 복구가 밀려 있다는 뜻이다. */
    @GetMapping("/reservation")
    public ReservationResponse reservation(@PathVariable long couponId) {
        Campaign campaign = campaignClient.getStarted(couponId);
        return new ReservationResponse(couponId, campaign.totalLimit(), campaign.perMemberLimit(),
                reservations.redisCount(couponId), reservations.redisSlotsSize(couponId),
                reservations.redisPendingSize(couponId));
    }

    public record IssueRequest(@TlaConstant("Users") @NotBlank @Size(max = 64) String userId,
                               @TlaConstant("RequestIds") @NotBlank @Size(max = 64) String requestId) {
    }

    public record IssueResponse(long couponId, String userId, String requestId, IssueResult result) {
    }

    public record ReservationResponse(long couponId, long limit, int perMemberLimit,
                                      long redisCount, long redisSlots, long redisPending) {
    }
}
