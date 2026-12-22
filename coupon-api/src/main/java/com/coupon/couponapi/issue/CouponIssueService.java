package com.coupon.couponapi.issue;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.couponapi.campaign.Campaign;
import com.coupon.couponapi.campaign.CampaignClient;
import com.coupon.couponapi.config.CouponProperties;
import com.coupon.couponapi.member.MemberClient;
import com.coupon.couponapi.publish.CouponEventPublisher;
import com.coupon.couponapi.publish.PublishOutcome;
import com.coupon.couponapi.reservation.CouponReservationRepository;
import com.coupon.couponapi.reservation.Reservation;
import com.coupon.couponapi.reservation.ReserveResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * 명세의 coupon-api 서버 s 한 대가 요청 하나를 처리하는 흐름.
 * 여러 인스턴스와 요청 스레드가 이 서비스를 동시에 실행하는 것이 명세의 Servers 다.
 *
 * 캠페인이 진행 중이 아니면 Request 로 받아들이지 않는다. 명세의 인스턴스는 시작한 캠페인 하나다.
 *
 * <pre>
 * Request -> CheckMember -> ReserveAtomic -> Publish
 *                                         -> PublishFailCompensate       (첫 시도가 확실히 실패, 재시도 요청이 아님)
 *                                         -> PublishAmbiguousFailure ... (불확실한 실패, 재시도)
 *                                         -> PublishGiveUp               (이미 발행됐을 수 있어 선점을 유지한 채 포기)
 * </pre>
 *
 * 같은 요청 ID 로 다시 요청하면 앞서 선점한 자리를 재사용해 같은 메시지를 다시 발행한다 (R02.5).
 * 앞선 요청이 발행 전에 죽었으면 이때 발급되고, 이미 발행됐으면 coupon-consumer 가 중복을 무시한다.
 */
@Service
@TlaConstant("Servers")
public class CouponIssueService {

    private static final Logger log = LoggerFactory.getLogger(CouponIssueService.class);

    private final CampaignClient campaignClient;
    private final MemberClient memberClient;
    private final CouponReservationRepository reservations;
    private final CouponEventPublisher publisher;
    private final int maxPublishAttempts;

    public CouponIssueService(CampaignClient campaignClient,
                              MemberClient memberClient,
                              CouponReservationRepository reservations,
                              CouponEventPublisher publisher,
                              CouponProperties properties) {
        this.campaignClient = campaignClient;
        this.memberClient = memberClient;
        this.reservations = reservations;
        this.publisher = publisher;
        this.maxPublishAttempts = properties.publish().maxAttempts();
    }

    public IssueResult issue(long couponId, @TlaConstant("Users") String userId,
                             @TlaConstant("RequestIds") String requestId) {
        Campaign campaign = campaignClient.getStarted(couponId);
        IssueProcess s = IssueProcess.request(couponId, userId, requestId);

        // CheckMember(s)
        if (!memberClient.checkMember(s.req())) {
            s.finish();
            return IssueResult.NOT_MEMBER;
        }
        s.toReserve();

        // ReserveAtomic(s)
        Reservation reserved = reservations.reserveAtomic(campaign, s.req(), s.reqId());
        return switch (reserved.result()) {
            case MEMBER_LIMIT -> {
                s.finish();
                yield IssueResult.MEMBER_LIMIT;
            }
            case SOLD_OUT -> {
                s.finish();
                yield IssueResult.SOLD_OUT;
            }
            case OK, REPLAYED -> {
                s.toPublish(reserved.slot(), reserved.result() == ReserveResult.REPLAYED);
                yield publishUntilDone(s);
            }
        };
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
                    s.finish();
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

    /** 명세 PublishFailCompensate(s): 가드 publishAttempts[s] = 0 /\ ~replaying[s]. */
    @TlaAction("PublishFailCompensate")
    IssueResult publishFailCompensate(IssueProcess s) {
        if (s.mayBePublished()) {
            throw new IllegalStateException("이미 발행됐을 수 있는 선점은 보상할 수 없습니다");
        }
        if (!reservations.publishFailCompensate(s.couponId(), s.req(), s.reqSlot(), s.reqId())) {
            // 그 사이 같은 요청 ID 의 재시도가 이 자리를 재사용했다(또는 Redis 가 자리를 잃었다).
            log.warn("coupon {} user {} slot {}: 재시도가 재사용한 자리라 선점을 유지합니다",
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

    /** 명세 PublishGiveUp(s): 가드 publishAttempts[s] > 0 \/ replaying[s]. 선점을 유지한다. */
    @TlaAction("PublishGiveUp")
    IssueResult publishGiveUp(IssueProcess s) {
        if (!s.mayBePublished()) {
            throw new IllegalStateException("발행됐을 가능성이 없는 선점은 포기할 수 없습니다");
        }
        log.error("coupon {} user {} slot {}: Kafka 발행 결과를 확인하지 못해 선점을 유지한 채 포기합니다. 같은 요청 ID 로 재시도하거나 대사(reconciliation) 필요",
                s.couponId(), s.req(), s.reqSlot());
        s.finish();
        return IssueResult.PUBLISH_PENDING;
    }
}
