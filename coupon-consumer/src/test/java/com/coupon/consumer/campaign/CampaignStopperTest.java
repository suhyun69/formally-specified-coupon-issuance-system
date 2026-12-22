package com.coupon.consumer.campaign;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.coupon.common.campaign.CampaignState;
import com.coupon.consumer.campaign.CampaignService.CampaignConflictException;
import com.coupon.consumer.domain.Campaign;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;

/** 명세 ConfirmStop: 멈춘 뒤 임대 시간이 지나야 성공으로 응답한다. */
class CampaignStopperTest {

    private static final Instant T0 = Instant.parse("2026-12-24T00:00:00Z");

    private final CampaignService service = mock(CampaignService.class);
    private final CampaignStopper stopper =
            new CampaignStopper(service, Duration.ofMillis(150), Duration.ofMillis(50));

    @Test
    void 임대_시간과_여유만큼_기다린_뒤에_돌아온다() {
        Campaign paused = campaign(CampaignState.PAUSED, T0);
        when(service.pause(1L)).thenReturn(paused);
        when(service.get(1L)).thenReturn(paused);

        long start = System.nanoTime();
        assertThat(stopper.pause(1L)).isSameAs(paused);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(Duration.ofMillis(200));
    }

    @Test
    void 기다리는_사이_재개됐다가_다시_멈추면_다시_기다린다() {
        Campaign first = campaign(CampaignState.PAUSED, T0);
        Campaign second = campaign(CampaignState.PAUSED, T0.plusMillis(100));
        when(service.pause(1L)).thenReturn(first);
        when(service.get(1L)).thenReturn(second);

        assertThat(stopper.pause(1L)).isSameAs(second);
        verify(service, times(2)).get(1L);
    }

    @Test
    void 기다리는_사이_재개되면_성공으로_응답하지_않는다() {
        Campaign paused = campaign(CampaignState.PAUSED, T0);
        Campaign active = campaign(CampaignState.ACTIVE, T0);
        when(service.pause(1L)).thenReturn(paused);
        when(service.get(1L)).thenReturn(active);

        assertThatThrownBy(() -> stopper.pause(1L)).isInstanceOf(CampaignConflictException.class);
    }

    private static Campaign campaign(CampaignState state, Instant stoppedAt) {
        Campaign campaign = mock(Campaign.class);
        when(campaign.getId()).thenReturn(1L);
        when(campaign.getState()).thenReturn(state);
        when(campaign.getStoppedAt()).thenReturn(stoppedAt);
        return campaign;
    }
}
