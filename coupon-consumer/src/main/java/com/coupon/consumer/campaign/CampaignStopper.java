package com.coupon.consumer.campaign;

import com.coupon.common.campaign.CampaignState;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.consumer.campaign.CampaignService.CampaignConflictException;
import com.coupon.consumer.domain.Campaign;
import java.time.Duration;
import java.time.Instant;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 캠페인을 중지·종료하고, 새 발급이 완전히 멈춘 뒤에 돌아온다 (R07).
 *
 * <p>coupon-api 는 읽은 상태를 임대 시간 동안만 쓴다. DB 에 저장한 뒤 그 시간만큼 기다리면 저장 전에 읽은
 * 상태는 모두 만료되므로, 성공으로 응답한 뒤에는 어느 서버도 새 자리를 선점하지 못한다.
 * 기다리는 동안 DB 트랜잭션을 잡고 있지 않도록 {@link CampaignService} 와 나눈다.
 */
@Component
public class CampaignStopper {

    private final CampaignService service;
    private final Duration wait;

    /**
     * @param lease  명세의 Lease. coupon-api 에는 캠페인 응답으로 알려 준다
     * @param margin 이 서버와 Redis 의 시계 빠르기 차이를 덮는 여유
     */
    public CampaignStopper(CampaignService service,
                           @TlaConstant("Lease") @Value("${coupon.campaign.state-lease}") Duration lease,
                           @Value("${coupon.campaign.stop-margin}") Duration margin) {
        if (lease.toMillis() <= 0 || margin.isNegative()) {
            throw new IllegalArgumentException("state-lease 는 1ms 이상, stop-margin 은 0 이상이어야 합니다");
        }
        this.service = service;
        this.wait = lease.plus(margin);
    }

    public Campaign pause(long couponId) {
        return confirmStop(service.pause(couponId));
    }

    public Campaign end(long couponId) {
        return confirmStop(service.end(couponId));
    }

    /**
     * 명세 ConfirmStop. 이미 멈춰 있던 캠페인이어도 앞선 요청의 기다림이 끝났는지 알 수 없으므로 똑같이 기다린다.
     * 기다리는 사이 재개됐다가 다시 멈췄으면 그 시점부터 다시 기다린다.
     */
    @TlaAction("ConfirmStop")
    @TlaConstant(value = "WaitForLease", modelValue = "TRUE")
    private Campaign confirmStop(Campaign stopped) {
        while (true) {
            Instant stoppedAt = stopped.getStoppedAt();
            try {
                Thread.sleep(wait);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("발급이 멈췄는지 확인하지 못했습니다: " + stopped.getId(), e);
            }
            stopped = service.get(stopped.getId());
            if (stopped.getState() == CampaignState.ACTIVE) {
                throw new CampaignConflictException("멈추는 동안 캠페인이 재개됐습니다: " + stopped.getId());
            }
            if (stoppedAt.equals(stopped.getStoppedAt())) {
                return stopped;
            }
        }
    }
}
