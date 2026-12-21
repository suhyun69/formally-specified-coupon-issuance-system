package com.coupon.couponapi.issue;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.couponapi.config.CouponProperties;
import com.coupon.couponapi.member.MemberClient;
import com.coupon.couponapi.publish.CouponEventPublisher;
import com.coupon.couponapi.publish.PublishOutcome;
import com.coupon.couponapi.reservation.CouponReservationRepository;
import com.coupon.couponapi.reservation.ReserveResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * 명세의 coupon-api 서버 s 한 대가 요청 하나를 처리하는 흐름.
 * 여러 인스턴스와 요청 스레드가 이 서비스를 동시에 실행하는 것이 명세의 Servers 다.
 *
 * <pre>
 * Request -> CheckMember -> ReserveAtomic -> Publish
 *                                         -> PublishFailCompensate       (첫 시도가 확실히 실패)
 *                                         -> PublishAmbiguousFailure ... (불확실한 실패, 재시도)
 *                                         -> PublishGiveUp               (불확실한 실패 뒤 포기)
 * </pre>
 */
@Service
@TlaConstant("Servers")
public class CouponIssueService {

    private static final Logger log = LoggerFactory.getLogger(CouponIssueService.class);

    private final MemberClient memberClient;
    private final CouponReservationRepository reservations;
    private final CouponEventPublisher publisher;
    private final int maxPublishAttempts;

    public CouponIssueService(MemberClient memberClient,
                              CouponReservationRepository reservations,
                              CouponEventPublisher publisher,
                              CouponProperties properties) {
        this.memberClient = memberClient;
        this.reservations = reservations;
        this.publisher = publisher;
        this.maxPublishAttempts = properties.publish().maxAttempts();
    }

    public IssueResult issue(long couponId, @TlaConstant("Users") String userId) {
        IssueProcess s = IssueProcess.request(couponId, userId);

        // CheckMember(s)
        if (!memberClient.checkMember(s.req())) {
            s.finish();
            return IssueResult.NOT_MEMBER;
        }
        s.toReserve();

        // ReserveAtomic(s)
        ReserveResult reserved = reservations.reserveAtomic(s.couponId(), s.req());
        if (reserved != ReserveResult.OK) {
            s.finish();
            return reserved == ReserveResult.DUPLICATE ? IssueResult.DUPLICATE : IssueResult.SOLD_OUT;
        }
        s.toPublish();

        return publishUntilDone(s);
    }

    private IssueResult publishUntilDone(IssueProcess s) {
        CouponIssuedEvent event = new CouponIssuedEvent(s.couponId(), s.req());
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
                    // 앞선 불확실한 시도의 메시지가 이미 기록됐을 수 있으면 보상하면 안 된다.
                    return s.publishAttempts() == 0 ? publishFailCompensate(s) : publishGiveUp(s);
                }
                case AMBIGUOUS_FAILURE -> publishAmbiguousFailure(s);
            }
        }
    }

    /** 명세 PublishFailCompensate(s): 가드 publishAttempts[s] = 0. */
    @TlaAction("PublishFailCompensate")
    IssueResult publishFailCompensate(IssueProcess s) {
        if (s.publishAttempts() != 0) {
            throw new IllegalStateException("불확실한 발행 시도가 있었던 선점은 보상할 수 없습니다");
        }
        reservations.publishFailCompensate(s.couponId(), s.req());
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

    /** 명세 PublishGiveUp(s): 가드 publishAttempts[s] > 0. 선점을 유지한다. */
    @TlaAction("PublishGiveUp")
    IssueResult publishGiveUp(IssueProcess s) {
        if (s.publishAttempts() == 0) {
            throw new IllegalStateException("불확실한 발행 시도 없이 포기할 수 없습니다");
        }
        log.error("coupon {} user {}: Kafka 발행 결과를 확인하지 못해 선점을 유지한 채 포기합니다. 대사(reconciliation) 필요",
                s.couponId(), s.req());
        s.finish();
        return IssueResult.PUBLISH_PENDING;
    }
}
