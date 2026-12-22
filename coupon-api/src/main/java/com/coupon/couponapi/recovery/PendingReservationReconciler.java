package com.coupon.couponapi.recovery;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaVariable;
import com.coupon.couponapi.campaign.CampaignClient;
import com.coupon.couponapi.config.CouponProperties;
import com.coupon.couponapi.publish.CouponEventPublisher;
import com.coupon.couponapi.publish.PublishOutcome;
import com.coupon.couponapi.reservation.CouponReservationRepository;
import java.time.Duration;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Redis 에만 남은 선점을 찾아 다시 발행한다 (명세 R04.5).
 * 발행 결과를 몰라 PUBLISH_PENDING 으로 끝났거나, 선점한 뒤 coupon-api 가 죽은 경우다.
 *
 * <pre>
 * ClaimPending -> RepublishPending -> SettlePending
 *              -> (실패) 그대로 두고 다음 번에 다시 고른다. 보상하지 않는다
 * </pre>
 *
 * 이미 발행됐던 선점을 다시 발행해도 coupon-consumer 가 중복을 무시한다 (R03).
 * 인스턴스마다 돌고, 여러 인스턴스가 같은 선점을 골라도 안전하다.
 */
@Component
@TlaConstant("Reconcilers")
public class PendingReservationReconciler {

    private static final Logger log = LoggerFactory.getLogger(PendingReservationReconciler.class);

    private final CampaignClient campaignClient;
    private final CouponReservationRepository reservations;
    private final CouponEventPublisher publisher;
    private final Duration minAge;

    public PendingReservationReconciler(CampaignClient campaignClient, CouponReservationRepository reservations,
                                        CouponEventPublisher publisher, CouponProperties properties) {
        this.campaignClient = campaignClient;
        this.reservations = reservations;
        this.publisher = publisher;
        this.minAge = properties.recovery().minAge();
    }

    @TlaConstant(value = "RecoverPending", modelValue = "TRUE")
    @Scheduled(fixedDelayString = "${coupon.recovery.interval}", initialDelayString = "${coupon.recovery.interval}")
    public void recover() {
        try {
            for (long couponId : campaignClient.startedCouponIds()) {
                if (!recover(couponId)) {
                    return; // Kafka 장애로 보고 다음 번에 다시 한다
                }
            }
        } catch (RuntimeException e) {
            // 선점은 미확인 목록에 남아 있으므로 다음 번에 다시 한다.
            log.warn("선점 복구를 마치지 못했습니다. 다음 번에 다시 합니다", e);
        }
    }

    /** @return 다시 발행하지 못한 선점이 있으면 false */
    private boolean recover(long couponId) {
        int recovered = 0;
        // 고른 선점은 시각이 바뀌어 minAge 동안 다시 나오지 않으므로 이 반복은 끝난다.
        Optional<CouponIssuedEvent> claimed;
        while ((claimed = reservations.claimPending(couponId, minAge)).isPresent()) {
            if (!republishPending(claimed.get())) {
                return false;
            }
            recovered++;
        }
        if (recovered > 0) {
            log.info("coupon {}: Redis 에만 남아 있던 선점 {}건을 다시 발행했습니다", couponId, recovered);
        }
        return true;
    }

    /** 명세 RepublishPending(c), SettlePending(c). 실패하면 아무것도 되돌리지 않는다(RecoverFail). */
    @TlaAction("RepublishPending")
    private boolean republishPending(@TlaVariable("recMsg") CouponIssuedEvent event) {
        PublishOutcome outcome = publisher.publish(event);
        if (outcome != PublishOutcome.ACKED) {
            log.warn("선점을 다시 발행하지 못했습니다 ({}). 다음 번에 다시 합니다: {}", outcome, event);
            return false;
        }
        reservations.settlePending(event);
        return true;
    }
}
