package com.coupon.couponapi.issue;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.couponapi.campaign.Campaign;
import com.coupon.couponapi.campaign.CampaignClient;
import com.coupon.couponapi.campaign.CampaignClient.CampaignApiUnavailableException;
import com.coupon.couponapi.config.CouponProperties;
import com.coupon.couponapi.issue.IssuedResultClient.ResultUnavailableException;
import com.coupon.couponapi.member.MemberClient;
import com.coupon.couponapi.member.MemberClient.MemberApiUnavailableException;
import com.coupon.couponapi.publish.CouponEventPublisher;
import com.coupon.couponapi.publish.PublishOutcome;
import com.coupon.couponapi.reservation.CouponReservationRepository;
import com.coupon.couponapi.reservation.Reservation;
import com.coupon.couponapi.reservation.ReserveResult;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

/**
 * 명세의 coupon-api 서버 s 한 대가 요청 하나를 처리하는 흐름.
 * 여러 인스턴스와 요청 스레드가 이 서비스를 동시에 실행하는 것이 명세의 Servers 다.
 *
 * 캠페인을 시작하지 않았으면 Request 로 받아들이지 않는다. 명세의 인스턴스는 시작한 캠페인 하나다.
 *
 * <pre>
 * Request -> CheckMember -> CheckEligibility -> ReserveAtomic -> Publish -> SettleReservation
 *                                         -> PublishFailCompensate       (첫 시도가 확실히 실패, 재시도 요청이 아님)
 *                                         -> PublishAmbiguousFailure ... (불확실한 실패, 재시도)
 *                                         -> PublishGiveUp               (이미 발행됐을 수 있어 선점을 유지한 채 포기)
 * </pre>
 *
 * 자격은 요청을 처리할 때의 회원 등급으로 판정하고, 그 뒤에 등급이 바뀌어도 발급을 취소하지 않는다 (R05).
 * 토픽에는 자격을 확인하고 선점한 요청만 가므로 coupon-consumer 는 자격을 다시 확인하지 않는다.
 *
 * 발급 기간은 reserveAtomic 이 Redis 시계로 확인한다. 기간 안에 선점한 요청은 종료 시각이 지나도 끝까지 발급한다 (R06).
 *
 * 캠페인 상태는 유효 시간 동안만 믿고, 지났으면 다시 읽는다. 중지·종료가 성공으로 응답한 뒤에는 새로 선점하지 않지만,
 * 그 전에 선점한 요청은 끝까지 발급한다 (R07).
 *
 * 같은 요청 ID 로 다시 요청하면 앞서 선점한 자리를 재사용해 같은 메시지를 다시 발행한다 (R03).
 * 앞선 요청이 발행 전에 죽었으면 이때 발급되고, 이미 발행됐으면 coupon-consumer 가 중복을 무시한다.
 *
 * 발급이 끝난 뒤 응답이 유실돼 재시도한 요청에는 기존 결과(ISSUED)로 답한다. Redis 가 선점 기록을 잃었거나 Kafka 가
 * 멈췄으면 위 규칙만으로는 다르게 답할 수 있으므로, ISSUED 가 아닌 답을 하기 전에 DB 를 확인한다 (R08).
 *
 * 도중에 죽거나 포기한 선점은 Redis 의 미확인 목록에 남아 PendingReservationReconciler 가 이어서 발행한다 (R04.5).
 */
@Service
@TlaConstant("Servers")
public class CouponIssueService {

    private static final Logger log = LoggerFactory.getLogger(CouponIssueService.class);

    private static final int MAX_LEASE_RENEWALS = 3;

    private final CampaignClient campaignClient;
    private final MemberClient memberClient;
    private final CouponReservationRepository reservations;
    private final CouponEventPublisher publisher;
    private final IssuedResultClient issuedResults;
    private final int maxPublishAttempts;

    public CouponIssueService(CampaignClient campaignClient,
                              MemberClient memberClient,
                              CouponReservationRepository reservations,
                              CouponEventPublisher publisher,
                              IssuedResultClient issuedResults,
                              CouponProperties properties) {
        this.campaignClient = campaignClient;
        this.memberClient = memberClient;
        this.reservations = reservations;
        this.publisher = publisher;
        this.issuedResults = issuedResults;
        this.maxPublishAttempts = properties.publish().maxAttempts();
    }

    public IssueResult issue(long couponId, @TlaConstant("Users") String userId,
                             @TlaConstant("RequestIds") String requestId) {
        IssueResult result;
        try {
            result = process(couponId, userId, requestId);
        } catch (MemberApiUnavailableException | DataAccessException e) {
            // member-api 나 Redis 장애. 이미 발급된 요청이면 이 둘이 없어도 답할 수 있다.
            if (isIssuedQuietly(couponId, userId, requestId)) {
                return IssueResult.ISSUED;
            }
            throw e;
        }
        return result == IssueResult.ISSUED ? result : existingResultOr(result, couponId, userId, requestId);
    }

    /**
     * 이미 발급된 요청이면 ISSUED, 아니면 원래 답.
     * 명세 LookupFail(s): 확인하지 못했으면 거절하지 않고 예외(503)로 재시도하게 한다. PUBLISH_PENDING 은
     * "발급되지 않음"이라는 뜻이 아니므로 그대로 답한다.
     */
    @TlaAction("LookupFail")
    @TlaConstant(value = "UnavailableOnLookupFail", modelValue = "TRUE")
    private IssueResult existingResultOr(IssueResult result, long couponId, String userId, String requestId) {
        try {
            return issuedResults.isIssued(couponId, userId, requestId) ? IssueResult.ISSUED : result;
        } catch (ResultUnavailableException e) {
            if (result == IssueResult.PUBLISH_PENDING) {
                return result;
            }
            throw e;
        }
    }

    private boolean isIssuedQuietly(long couponId, String userId, String requestId) {
        try {
            return issuedResults.isIssued(couponId, userId, requestId);
        } catch (ResultUnavailableException e) {
            return false; // 부르는 쪽이 원래 장애를 503 으로 알린다
        }
    }

    private IssueResult process(long couponId, String userId, String requestId) {
        Campaign campaign = campaignClient.getStarted(couponId);
        IssueProcess s = IssueProcess.request(couponId, userId, requestId);

        // CheckMember(s)
        Optional<MemberGrade> grade = memberClient.checkMember(s.req());
        if (grade.isEmpty()) {
            s.finish();
            return IssueResult.NOT_MEMBER;
        }
        checkEligibility(s, campaign, grade.get());

        // ReserveAtomic(s)
        Reservation reserved = reservations.reserveAtomic(campaign, s.req(), s.reqId(), s.eligible());
        for (int i = 0; reserved.result() == ReserveResult.LEASE_EXPIRED && i < MAX_LEASE_RENEWALS; i++) {
            campaign = campaignClient.renew(campaign);
            reserved = reservations.reserveAtomic(campaign, s.req(), s.reqId(), s.eligible());
        }
        return switch (reserved.result()) {
            case MEMBER_LIMIT -> {
                s.finish();
                yield IssueResult.MEMBER_LIMIT;
            }
            case SOLD_OUT -> {
                s.finish();
                yield IssueResult.SOLD_OUT;
            }
            case NOT_ELIGIBLE -> {
                s.finish();
                yield IssueResult.NOT_ELIGIBLE;
            }
            case NOT_OPEN -> {
                s.finish();
                yield IssueResult.NOT_OPEN;
            }
            case CLOSED -> {
                s.finish();
                yield IssueResult.CLOSED;
            }
            case PAUSED -> {
                s.finish();
                yield IssueResult.PAUSED;
            }
            case ENDED -> {
                s.finish();
                yield IssueResult.ENDED;
            }
            // 상태를 읽을 때마다 유효 시간이 지나 있음. 멈춘 캠페인일 수 있으므로 발급하지 않는다.
            case LEASE_EXPIRED -> throw new CampaignApiUnavailableException(null);
            case OK, REPLAYED -> {
                s.toPublish(reserved.slot(), reserved.result() == ReserveResult.REPLAYED);
                yield publishUntilDone(s);
            }
        };
    }

    /**
     * 명세 R05 의 CheckEligibility(s). 대상이 아니어도 여기서 거절하지 않는다. 대상일 때 선점한 요청의 재시도라면
     * 그 쿠폰은 이미 발급됐거나 곧 발급되므로, 선점 기록이 있는지 reserveAtomic 이 확인한 뒤에 거절한다.
     */
    @TlaAction("CheckEligibility")
    @TlaConstant(value = "EligibilityCheck", modelValue = "TRUE")
    void checkEligibility(IssueProcess s, Campaign campaign, MemberGrade grade) {
        s.toReserve(campaign.eligibleGrades().contains(grade));
    }

    private IssueResult publishUntilDone(IssueProcess s) {
        CouponIssuedEvent event = new CouponIssuedEvent(s.couponId(), s.req(), s.reqSlot(), s.reqId());
        while (true) {
            // PublishGiveUp(s) 의 첫 번째 경우: publishAttempts[s] = MaxPublishAttempts
            if (s.publishAttempts() >= maxPublishAttempts) {
                return publishGiveUp(s);
            }
            PublishOutcome outcome = publisher.publish(event);
            switch (outcome) {
                case ACKED -> {
                    // Publish(s)
                    s.toSettle();
                    settleReservation(s, event);
                    return IssueResult.ISSUED;
                }
                case DEFINITE_FAILURE -> {
                    // 앞선 시도나 앞선 요청의 메시지가 이미 기록됐을 수 있으면 보상하면 안 된다.
                    return s.mayBePublished() ? publishGiveUp(s) : publishFailCompensate(s);
                }
                case AMBIGUOUS_FAILURE -> publishAmbiguousFailure(s);
            }
        }
    }

    /**
     * 명세 SettleReservation(s): 발행이 확인된 선점을 미확인 목록에서 뺀다.
     * 이미 발행됐으므로 여기서 실패해도 결과는 ISSUED 다. 목록에 남은 선점은 복구 작업이 한 번 더 발행하고,
     * 중복은 coupon-consumer 가 무시한다.
     */
    @TlaAction("SettleReservation")
    void settleReservation(IssueProcess s, CouponIssuedEvent event) {
        try {
            reservations.settlePending(event);
        } catch (RuntimeException e) {
            log.warn("발행은 됐지만 미확인 목록에서 빼지 못했습니다. 복구 작업이 한 번 더 발행합니다: {}", event, e);
        }
        s.finish();
    }

    /** 명세 PublishFailCompensate(s): 가드 publishAttempts[s] = 0 /\ ~replaying[s]. */
    @TlaAction("PublishFailCompensate")
    IssueResult publishFailCompensate(IssueProcess s) {
        if (s.mayBePublished()) {
            throw new IllegalStateException("이미 발행됐을 수 있는 선점은 보상할 수 없습니다");
        }
        if (!reservations.publishFailCompensate(s.couponId(), s.req(), s.reqSlot(), s.reqId())) {
            // 그 사이 같은 요청 ID 의 재시도나 복구 작업이 이 자리를 재사용했다(또는 Redis 가 자리를 잃었다).
            log.warn("coupon {} user {} slot {}: 재시도나 복구 작업이 재사용한 자리라 선점을 유지합니다",
                    s.couponId(), s.req(), s.reqSlot());
            s.finish();
            return IssueResult.PUBLISH_PENDING;
        }
        log.warn("coupon {} user {}: Kafka 발행이 확실히 실패해 선점을 되돌렸습니다", s.couponId(), s.req());
        s.finish();
        return IssueResult.FAILED;
    }

    /** 명세 PublishAmbiguousFailure(s): 보상하지 않고 재발행한다. */
    @TlaAction("PublishAmbiguousFailure")
    void publishAmbiguousFailure(IssueProcess s) {
        s.recordAmbiguousFailure();
        log.warn("coupon {} user {}: Kafka 발행 결과를 알 수 없어 재시도합니다 ({}/{})",
                s.couponId(), s.req(), s.publishAttempts(), maxPublishAttempts);
    }

    /** 명세 PublishGiveUp(s): 가드 publishAttempts[s] > 0 \/ replaying[s]. 선점을 유지한다. 미확인 목록에 남아 복구 작업이 이어받는다. */
    @TlaAction("PublishGiveUp")
    IssueResult publishGiveUp(IssueProcess s) {
        if (!s.mayBePublished()) {
            throw new IllegalStateException("발행됐을 가능성이 없는 선점은 포기할 수 없습니다");
        }
        log.error("coupon {} user {} slot {}: Kafka 발행 결과를 확인하지 못해 선점을 유지한 채 포기합니다. 복구 작업이 다시 발행합니다",
                s.couponId(), s.req(), s.reqSlot());
        s.finish();
        return IssueResult.PUBLISH_PENDING;
    }
}
