package com.coupon.consumer.web;

import com.coupon.common.campaign.CampaignState;
import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaAction;
import com.coupon.consumer.campaign.CampaignService;
import com.coupon.consumer.campaign.CampaignService.CampaignConflictException;
import com.coupon.consumer.campaign.CampaignService.CampaignNotFoundException;
import com.coupon.consumer.campaign.CampaignStopper;
import com.coupon.consumer.domain.Campaign;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/campaigns")
public class CampaignController {

    /** reserve_atomic.lua 가 회원의 자리를 1번부터 차례로 확인하므로 너무 큰 값은 받지 않는다. */
    static final int MAX_PER_MEMBER_LIMIT = 100;

    private final CampaignService service;
    private final CampaignStopper stopper;
    private final Duration stateLease;

    public CampaignController(CampaignService service, CampaignStopper stopper,
                              @Value("${coupon.campaign.state-lease}") Duration stateLease) {
        this.service = service;
        this.stopper = stopper;
        this.stateLease = stateLease;
    }

    @PostMapping
    public ResponseEntity<CampaignResponse> create(@Valid @RequestBody CreateRequest request) {
        Campaign campaign = service.create(request.couponId(), request.name(),
                request.totalLimit(), request.perMemberLimit(),
                request.eligibleGrades() == null ? MemberGrade.ALL : request.eligibleGrades(),
                request.period() == null ? IssuePeriod.ALWAYS : request.period());
        return ResponseEntity.created(URI.create("/api/campaigns/" + campaign.getId()))
                .body(response(campaign));
    }

    /** coupon-api 가 설정과 상태를 읽는 엔드포인트. 명세 ReadState(s). coupon-api 는 상태를 stateLeaseMs 동안만 믿는다. */
    @TlaAction("ReadState")
    @GetMapping("/{couponId}")
    public CampaignResponse get(@PathVariable long couponId) {
        return response(service.get(couponId));
    }

    /** coupon-api 의 선점 복구 작업이 확인할 캠페인 목록. */
    @GetMapping("/started")
    public List<Long> started() {
        return service.startedCouponIds();
    }

    /** 시작 전에만 바꿀 수 있다. 시작했으면 409. */
    @PutMapping("/{couponId}/limits")
    public CampaignResponse changeLimits(@PathVariable long couponId, @Valid @RequestBody LimitsRequest request) {
        return response(service.changeLimits(couponId, request.totalLimit(), request.perMemberLimit()));
    }

    /** 시작 전에만 바꿀 수 있다. 시작했으면 409. */
    @PutMapping("/{couponId}/eligible-grades")
    public CampaignResponse changeEligibleGrades(@PathVariable long couponId,
                                                 @Valid @RequestBody EligibleGradesRequest request) {
        return response(service.changeEligibleGrades(couponId, request.eligibleGrades()));
    }

    /** 시작 전에만 바꿀 수 있다. 시작했으면 409. 생략한 시각은 제한이 없어진다. */
    @PutMapping("/{couponId}/period")
    public CampaignResponse changePeriod(@PathVariable long couponId, @RequestBody IssuePeriod period) {
        return response(service.changePeriod(couponId, period));
    }

    /** 설정을 고정하고 요청을 받기 시작한다. 쿠폰은 발급 기간 안에만 새로 발급된다. */
    @PostMapping("/{couponId}/start")
    public CampaignResponse start(@PathVariable long couponId) {
        return response(service.start(couponId));
    }

    /** 새 발급이 완전히 멈춘 뒤에 응답한다. 그래서 state-lease 보다 오래 걸린다. */
    @PostMapping("/{couponId}/pause")
    public CampaignResponse pause(@PathVariable long couponId) {
        return response(stopper.pause(couponId));
    }

    /** coupon-api 에는 길어야 state-lease 뒤에 반영된다. */
    @PostMapping("/{couponId}/resume")
    public CampaignResponse resume(@PathVariable long couponId) {
        return response(service.resume(couponId));
    }

    /** 되돌릴 수 없다. 중지와 같이 새 발급이 완전히 멈춘 뒤에 응답한다. */
    @PostMapping("/{couponId}/end")
    public CampaignResponse end(@PathVariable long couponId) {
        return response(stopper.end(couponId));
    }

    private CampaignResponse response(Campaign campaign) {
        return CampaignResponse.of(campaign, stateLease);
    }

    @ExceptionHandler(CampaignNotFoundException.class)
    ProblemDetail notFound(CampaignNotFoundException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(CampaignConflictException.class)
    ProblemDetail conflict(CampaignConflictException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }

    /**
     * @param eligibleGrades 발급 대상 등급. 생략하면 모든 등급이 대상이다
     * @param period         발급 기간. 생략하면 제한이 없다
     */
    public record CreateRequest(
            @NotNull Long couponId,
            @NotBlank @Size(max = 100) String name,
            @NotNull @Positive Long totalLimit,
            @NotNull @Positive @Max(MAX_PER_MEMBER_LIMIT) Integer perMemberLimit,
            @Size(min = 1) Set<@NotNull MemberGrade> eligibleGrades,
            IssuePeriod period) {
    }

    public record EligibleGradesRequest(@NotEmpty Set<@NotNull MemberGrade> eligibleGrades) {
    }

    public record LimitsRequest(
            @NotNull @Positive Long totalLimit,
            @NotNull @Positive @Max(MAX_PER_MEMBER_LIMIT) Integer perMemberLimit) {
    }

    /**
     * @param state        시작한 캠페인의 상태. 시작 전이면 null
     * @param stateLeaseMs state 를 믿어도 되는 시간. 읽기 시작한 때부터 센다
     */
    public record CampaignResponse(long couponId, String name, long totalLimit, int perMemberLimit,
                                   Set<MemberGrade> eligibleGrades, IssuePeriod period, boolean started,
                                   CampaignState state, long stateLeaseMs) {
        static CampaignResponse of(Campaign campaign, Duration stateLease) {
            return new CampaignResponse(campaign.getId(), campaign.getName(), campaign.getTotalLimit(),
                    campaign.getPerMemberLimit(), campaign.getEligibleGrades(), campaign.getPeriod(),
                    campaign.isStarted(), campaign.isStarted() ? campaign.getState() : null, stateLease.toMillis());
        }
    }
}
