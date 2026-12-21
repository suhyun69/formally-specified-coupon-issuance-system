package com.coupon.couponapi.issue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.tla.TlaInvariant;
import com.coupon.couponapi.config.CouponProperties;
import com.coupon.couponapi.member.MemberClient;
import com.coupon.couponapi.publish.CouponEventPublisher;
import com.coupon.couponapi.publish.PublishOutcome;
import com.coupon.couponapi.reservation.CouponReservationRepository;
import com.coupon.couponapi.reservation.ReserveResult;
import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * 명세의 coupon-api 액션 순서와 가드를 검사한다. 외부 시스템은 목으로 대신한다.
 */
class CouponIssueServiceTest {

    private static final long COUPON = 1L;
    private static final String U = "u1";
    private static final int MAX_PUBLISH_ATTEMPTS = 3;

    private MemberClient memberClient;
    private CouponReservationRepository reservations;
    private CouponEventPublisher publisher;
    private CouponIssueService service;

    @BeforeEach
    void setUp() {
        memberClient = mock(MemberClient.class);
        reservations = mock(CouponReservationRepository.class);
        publisher = mock(CouponEventPublisher.class);
        CouponProperties properties = new CouponProperties(10_000,
                new CouponProperties.MemberApi("http://localhost", Duration.ofSeconds(1)),
                new CouponProperties.Publish(MAX_PUBLISH_ATTEMPTS, Duration.ofSeconds(1)),
                new CouponProperties.Topic(1, (short) 1));
        service = new CouponIssueService(memberClient, reservations, publisher, properties);
        when(memberClient.checkMember(anyString())).thenReturn(true);
        when(reservations.reserveAtomic(anyLong(), anyString())).thenReturn(ReserveResult.OK);
    }

    @Test
    @TlaInvariant("OnlyMembersIssued")
    void CheckMember_에서_거절되면_선점도_발행도_하지_않는다() {
        when(memberClient.checkMember(U)).thenReturn(false);

        assertThat(service.issue(COUPON, U)).isEqualTo(IssueResult.NOT_MEMBER);
        verify(reservations, never()).reserveAtomic(anyLong(), anyString());
        verify(publisher, never()).publish(any());
    }

    @Test
    @TlaInvariant({"IssuedOnlyIfReserved", "TopicOnlyReserved"})
    void 선점에_실패하면_발행하지_않는다() {
        when(reservations.reserveAtomic(COUPON, U)).thenReturn(ReserveResult.SOLD_OUT);
        assertThat(service.issue(COUPON, U)).isEqualTo(IssueResult.SOLD_OUT);

        when(reservations.reserveAtomic(COUPON, U)).thenReturn(ReserveResult.DUPLICATE);
        assertThat(service.issue(COUPON, U)).isEqualTo(IssueResult.DUPLICATE);

        verify(publisher, never()).publish(any());
    }

    @Test
    void Publish_ack_를_받으면_발급된다() {
        when(publisher.publish(any())).thenReturn(PublishOutcome.ACKED);

        assertThat(service.issue(COUPON, U)).isEqualTo(IssueResult.ISSUED);
        verify(publisher).publish(new CouponIssuedEvent(COUPON, U));
        verify(reservations, never()).publishFailCompensate(anyLong(), anyString());
    }

    @Test
    @TlaInvariant("RedisConsistent")
    void 첫_시도가_확실히_실패하면_PublishFailCompensate_로_선점을_되돌린다() {
        when(publisher.publish(any())).thenReturn(PublishOutcome.DEFINITE_FAILURE);

        assertThat(service.issue(COUPON, U)).isEqualTo(IssueResult.FAILED);
        verify(reservations).publishFailCompensate(COUPON, U);
    }

    @Test
    @TlaInvariant("TopicOnlyReserved")
    void 불확실한_실패_뒤_확실한_실패는_보상하지_않고_PublishGiveUp_한다() {
        // TLC 가 찾은 반례: 첫 시도가 실제로는 기록됐는데 두 번째 시도의 확실한 실패로 보상하면
        // topic 에는 메시지가 남고 redisUsers 에서는 빠진다.
        when(publisher.publish(any()))
                .thenReturn(PublishOutcome.AMBIGUOUS_FAILURE)
                .thenReturn(PublishOutcome.DEFINITE_FAILURE);

        assertThat(service.issue(COUPON, U)).isEqualTo(IssueResult.PUBLISH_PENDING);
        verify(reservations, never()).publishFailCompensate(anyLong(), anyString());
    }

    @Test
    @TlaInvariant("TopicOnlyReserved")
    void 불확실한_실패는_보상하지_않고_MaxPublishAttempts_까지_재발행한다() {
        when(publisher.publish(any())).thenReturn(PublishOutcome.AMBIGUOUS_FAILURE);

        assertThat(service.issue(COUPON, U)).isEqualTo(IssueResult.PUBLISH_PENDING);
        verify(publisher, times(MAX_PUBLISH_ATTEMPTS)).publish(any());
        verify(reservations, never()).publishFailCompensate(anyLong(), anyString());
    }

    @Test
    void 불확실한_실패_뒤_재발행이_성공하면_발급된다() {
        when(publisher.publish(any()))
                .thenReturn(PublishOutcome.AMBIGUOUS_FAILURE)
                .thenReturn(PublishOutcome.ACKED);

        assertThat(service.issue(COUPON, U)).isEqualTo(IssueResult.ISSUED);
        verify(publisher, times(2)).publish(any());
        verify(reservations, never()).publishFailCompensate(anyLong(), anyString());
    }

    @Test
    void IssueProcess_는_명세에_없는_전이를_거부한다() {
        IssueProcess s = IssueProcess.request(COUPON, U);
        assertThat(s.pc()).isEqualTo(Phase.CHECK_MEMBER);
        assertThat(s.pc().tlaValue()).isEqualTo("checkMember");

        org.assertj.core.api.Assertions.assertThatThrownBy(s::toPublish)
                .isInstanceOf(IllegalStateException.class);

        s.toReserve();
        s.toPublish();
        s.recordAmbiguousFailure();
        assertThat(s.publishAttempts()).isEqualTo(1);

        s.finish();
        assertThat(s.pc()).isEqualTo(Phase.IDLE);
        assertThat(s.req()).isNull();
        assertThat(s.publishAttempts()).isZero();
    }
}
