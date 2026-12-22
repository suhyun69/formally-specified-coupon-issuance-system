package com.coupon.couponapi.recovery;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.tla.TlaInvariant;
import com.coupon.couponapi.campaign.CampaignClient;
import com.coupon.couponapi.campaign.CampaignClient.CampaignApiUnavailableException;
import com.coupon.couponapi.config.CouponProperties;
import com.coupon.couponapi.publish.CouponEventPublisher;
import com.coupon.couponapi.publish.PublishOutcome;
import com.coupon.couponapi.reservation.CouponReservationRepository;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

/** 명세 R04.5 의 복구 순서(고르기 -> 발행 -> 정리)와 실패했을 때의 동작을 확인한다. */
class PendingReservationReconcilerTest {

    private static final Duration MIN_AGE = Duration.ofSeconds(60);
    private static final CouponIssuedEvent A = new CouponIssuedEvent(1L, "u1", 1, "r1");
    private static final CouponIssuedEvent B = new CouponIssuedEvent(1L, "u2", 1, "r1");
    private static final CouponIssuedEvent C = new CouponIssuedEvent(2L, "u1", 1, "r1");

    private final CampaignClient campaigns = mock(CampaignClient.class);
    private final CouponReservationRepository reservations = mock(CouponReservationRepository.class);
    private final CouponEventPublisher publisher = mock(CouponEventPublisher.class);
    private PendingReservationReconciler reconciler;

    @BeforeEach
    void setUp() {
        reconciler = new PendingReservationReconciler(campaigns, reservations, publisher, new CouponProperties(
                new CouponProperties.CampaignApi("http://localhost", Duration.ofSeconds(1)),
                new CouponProperties.MemberApi("http://localhost", Duration.ofSeconds(1)),
                new CouponProperties.Publish(3, Duration.ofSeconds(1)),
                new CouponProperties.Topic(1, (short) 1),
                new CouponProperties.Recovery(Duration.ofSeconds(10), MIN_AGE)));
        when(campaigns.startedCouponIds()).thenReturn(List.of(1L, 2L));
        when(reservations.claimPending(1L, MIN_AGE)).thenReturn(Optional.of(A), Optional.of(B), Optional.empty());
        when(reservations.claimPending(2L, MIN_AGE)).thenReturn(Optional.of(C), Optional.empty());
    }

    @Test
    @TlaInvariant({"ReservationsSettle", "NoStrandedReservation"})
    void 모든_캠페인의_미확인_선점을_발행한_뒤에_목록에서_뺀다() {
        when(publisher.publish(any())).thenReturn(PublishOutcome.ACKED);

        reconciler.recover();

        InOrder order = inOrder(publisher, reservations);
        for (CouponIssuedEvent event : List.of(A, B, C)) {
            order.verify(publisher).publish(event);
            order.verify(reservations).settlePending(event);
        }
    }

    @Test
    @TlaInvariant({"NoStrandedReservation", "TopicOnlyReserved"})
    void 발행에_실패하면_보상도_정리도_하지_않고_다음_번에_다시_한다() {
        when(publisher.publish(any())).thenReturn(PublishOutcome.DEFINITE_FAILURE, PublishOutcome.ACKED);

        reconciler.recover();
        verify(publisher, times(1)).publish(any()); // Kafka 장애 중에 나머지까지 기다리지 않는다
        verify(reservations, never()).settlePending(any());
        verify(reservations, never()).publishFailCompensate(anyLong(), anyString(), anyInt(), anyString());

        reconciler.recover();
        verify(reservations).settlePending(B);
        verify(reservations).settlePending(C);
    }

    @Test
    void 캠페인_목록을_읽지_못해도_예외를_밖으로_던지지_않는다() {
        when(campaigns.startedCouponIds()).thenThrow(new CampaignApiUnavailableException(null));

        assertThatCode(reconciler::recover).doesNotThrowAnyException();
        verify(publisher, never()).publish(any());
    }
}
