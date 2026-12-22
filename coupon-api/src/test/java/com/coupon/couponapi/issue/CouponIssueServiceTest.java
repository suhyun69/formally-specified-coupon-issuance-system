package com.coupon.couponapi.issue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.coupon.common.campaign.CampaignState;
import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaInvariant;
import com.coupon.couponapi.campaign.Campaign;
import com.coupon.couponapi.campaign.CampaignClient;
import com.coupon.couponapi.campaign.CampaignClient.CampaignNotStartedException;
import com.coupon.couponapi.config.CouponProperties;
import com.coupon.couponapi.issue.IssuedResultClient.ResultUnavailableException;
import com.coupon.couponapi.member.MemberClient;
import com.coupon.couponapi.member.MemberClient.MemberApiUnavailableException;
import com.coupon.couponapi.publish.CouponEventPublisher;
import com.coupon.couponapi.publish.PublishOutcome;
import com.coupon.couponapi.reservation.CouponReservationRepository;
import com.coupon.couponapi.reservation.Reservation;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * 명세의 coupon-api 액션 순서와 가드를 검사한다. 외부 시스템은 목으로 대신한다.
 */
class CouponIssueServiceTest {

    private static final long COUPON = 1L;
    private static final String U = "u1";
    private static final String REQUEST = "r1";
    private static final int SLOT = 2;
    private static final Campaign CAMPAIGN = new Campaign(COUPON, 10_000, 2, MemberGrade.ALL, IssuePeriod.ALWAYS, CampaignState.ACTIVE, Long.MAX_VALUE);
    private static final int MAX_PUBLISH_ATTEMPTS = 3;

    private CampaignClient campaignClient;
    private MemberClient memberClient;
    private CouponReservationRepository reservations;
    private CouponEventPublisher publisher;
    private IssuedResultClient issuedResults;
    private CouponIssueService service;

    @BeforeEach
    void setUp() {
        campaignClient = mock(CampaignClient.class);
        memberClient = mock(MemberClient.class);
        reservations = mock(CouponReservationRepository.class);
        publisher = mock(CouponEventPublisher.class);
        issuedResults = mock(IssuedResultClient.class);
        CouponProperties properties = new CouponProperties(
                new CouponProperties.CampaignApi("http://localhost", Duration.ofSeconds(1)),
                new CouponProperties.MemberApi("http://localhost", Duration.ofSeconds(1)),
                new CouponProperties.Publish(MAX_PUBLISH_ATTEMPTS, Duration.ofSeconds(1)),
                new CouponProperties.Topic(1, (short) 1),
                new CouponProperties.Recovery(Duration.ofSeconds(1), Duration.ofSeconds(1)));
        service = new CouponIssueService(campaignClient, memberClient, reservations, publisher, issuedResults, properties);
        when(campaignClient.getStarted(COUPON)).thenReturn(CAMPAIGN);
        when(memberClient.checkMember(anyString())).thenReturn(Optional.of(MemberGrade.BASIC));
        when(reservations.reserveAtomic(any(), anyString(), anyString(), anyBoolean())).thenReturn(Reservation.ok(SLOT));
    }

    @Test
    void 시작하지_않은_캠페인이면_회원_확인도_선점도_하지_않는다() {
        when(campaignClient.getStarted(COUPON)).thenThrow(new CampaignNotStartedException(COUPON));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> service.issue(COUPON, U, REQUEST))
                .isInstanceOf(CampaignNotStartedException.class);
        verify(memberClient, never()).checkMember(anyString());
        verify(reservations, never()).reserveAtomic(any(), anyString(), anyString(), anyBoolean());
    }

    @Test
    @TlaInvariant("NoReservationAfterStop")
    void 상태가_만료되면_다시_읽은_상태로_선점하고_계속_만료되면_발급하지_않는다() {
        Campaign renewed = new Campaign(COUPON, 10_000, 2, MemberGrade.ALL, IssuePeriod.ALWAYS, CampaignState.PAUSED, 1L);
        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.LEASE_EXPIRED);
        when(campaignClient.renew(CAMPAIGN)).thenReturn(renewed);
        when(reservations.reserveAtomic(renewed, U, REQUEST, true)).thenReturn(Reservation.PAUSED);
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.PAUSED);

        when(campaignClient.renew(any())).thenReturn(renewed);
        when(reservations.reserveAtomic(renewed, U, REQUEST, true)).thenReturn(Reservation.LEASE_EXPIRED);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> service.issue(COUPON, U, REQUEST))
                .isInstanceOf(CampaignClient.CampaignApiUnavailableException.class);
        verify(publisher, never()).publish(any());
    }

    @Test
    @TlaInvariant("OnlyMembersIssued")
    void CheckMember_에서_거절되면_선점도_발행도_하지_않는다() {
        when(memberClient.checkMember(U)).thenReturn(Optional.empty());

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.NOT_MEMBER);
        verify(reservations, never()).reserveAtomic(any(), anyString(), anyString(), anyBoolean());
        verify(publisher, never()).publish(any());
    }

    @Test
    @TlaInvariant({"OnlyEligibleIssued", "OnlyEligibleReserved"})
    void 대상_등급이_아니면_자격_없음으로_선점을_요청하고_발행하지_않는다() {
        Campaign vipOnly = new Campaign(COUPON, 10_000, 2, Set.of(MemberGrade.VIP), IssuePeriod.ALWAYS, CampaignState.ACTIVE, Long.MAX_VALUE);
        when(campaignClient.getStarted(COUPON)).thenReturn(vipOnly);
        when(reservations.reserveAtomic(vipOnly, U, REQUEST, false)).thenReturn(Reservation.NOT_ELIGIBLE);

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.NOT_ELIGIBLE);
        verify(reservations, never()).reserveAtomic(any(), anyString(), anyString(), eq(true));
        verify(publisher, never()).publish(any());

        when(memberClient.checkMember(U)).thenReturn(Optional.of(MemberGrade.VIP));
        when(publisher.publish(any())).thenReturn(PublishOutcome.ACKED);
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ISSUED);
        verify(reservations).reserveAtomic(vipOnly, U, REQUEST, true);
    }

    @Test
    @TlaInvariant("NoFalseRejection")
    void 선점한_뒤_등급이_바뀐_요청의_재시도는_거절하지_않는다() {
        Campaign vipOnly = new Campaign(COUPON, 10_000, 2, Set.of(MemberGrade.VIP), IssuePeriod.ALWAYS, CampaignState.ACTIVE, Long.MAX_VALUE);
        when(campaignClient.getStarted(COUPON)).thenReturn(vipOnly);
        when(reservations.reserveAtomic(vipOnly, U, REQUEST, false)).thenReturn(Reservation.replayed(SLOT));
        when(publisher.publish(any())).thenReturn(PublishOutcome.ACKED);

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ISSUED);
    }

    @Test
    @TlaInvariant({"IssuedOnlyIfReserved", "TopicOnlyReserved", "IssuedReservedInPeriod", "IssuedReservedBeforeStop"})
    void 선점에_실패하면_발행하지_않는다() {
        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.SOLD_OUT);
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.SOLD_OUT);

        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.NOT_OPEN);
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.NOT_OPEN);

        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.CLOSED);
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.CLOSED);

        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.PAUSED);
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.PAUSED);

        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.ENDED);
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ENDED);

        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.MEMBER_LIMIT);
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.MEMBER_LIMIT);

        verify(publisher, never()).publish(any());
    }

    @Test
    void Publish_ack_를_받으면_발급된다() {
        when(publisher.publish(any())).thenReturn(PublishOutcome.ACKED);

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ISSUED);
        CouponIssuedEvent event = new CouponIssuedEvent(COUPON, U, SLOT, REQUEST);
        org.mockito.InOrder order = org.mockito.Mockito.inOrder(publisher, reservations);
        order.verify(publisher).publish(event);
        order.verify(reservations).settlePending(event); // ack 를 받은 뒤에만 미확인 목록에서 뺀다
        verify(reservations, never()).publishFailCompensate(anyLong(), anyString(), anyInt(), anyString());
    }

    @Test
    @TlaInvariant("RedisConsistent")
    void 첫_시도가_확실히_실패하면_PublishFailCompensate_로_선점을_되돌린다() {
        when(publisher.publish(any())).thenReturn(PublishOutcome.DEFINITE_FAILURE);
        when(reservations.publishFailCompensate(COUPON, U, SLOT, REQUEST)).thenReturn(true);

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.FAILED);
        verify(reservations).publishFailCompensate(COUPON, U, SLOT, REQUEST);
    }

    @Test
    @TlaInvariant("TopicOnlyReserved")
    void 불확실한_실패_뒤_확실한_실패는_보상하지_않고_PublishGiveUp_한다() {
        // TLC 가 찾은 반례: 첫 시도가 실제로는 기록됐는데 두 번째 시도의 확실한 실패로 보상하면
        // topic 에는 메시지가 남고 redisSlots 에서는 빠진다.
        when(publisher.publish(any()))
                .thenReturn(PublishOutcome.AMBIGUOUS_FAILURE)
                .thenReturn(PublishOutcome.DEFINITE_FAILURE);

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.PUBLISH_PENDING);
        verify(reservations, never()).publishFailCompensate(anyLong(), anyString(), anyInt(), anyString());
    }

    @Test
    @TlaInvariant("TopicOnlyReserved")
    void 불확실한_실패는_보상하지_않고_MaxPublishAttempts_까지_재발행한다() {
        when(publisher.publish(any())).thenReturn(PublishOutcome.AMBIGUOUS_FAILURE);

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.PUBLISH_PENDING);
        verify(publisher, times(MAX_PUBLISH_ATTEMPTS)).publish(any());
        verify(reservations, never()).publishFailCompensate(anyLong(), anyString(), anyInt(), anyString());
    }

    @Test
    void 불확실한_실패_뒤_재발행이_성공하면_발급된다() {
        when(publisher.publish(any()))
                .thenReturn(PublishOutcome.AMBIGUOUS_FAILURE)
                .thenReturn(PublishOutcome.ACKED);

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ISSUED);
        verify(publisher, times(2)).publish(any());
        verify(reservations, never()).publishFailCompensate(anyLong(), anyString(), anyInt(), anyString());
    }

    @Test
    void 발행된_뒤_미확인_목록_정리가_실패해도_결과는_ISSUED_다() {
        when(publisher.publish(any())).thenReturn(PublishOutcome.ACKED);
        org.mockito.Mockito.doThrow(new IllegalStateException("redis down")).when(reservations).settlePending(any());

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ISSUED);
    }

    @Test
    @TlaInvariant("NoStrandedReservation")
    void 포기한_선점은_미확인_목록에_남긴다() {
        when(publisher.publish(any())).thenReturn(PublishOutcome.AMBIGUOUS_FAILURE);

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.PUBLISH_PENDING);
        verify(reservations, never()).settlePending(any());
    }

    @Test
    @TlaInvariant("OneReservationPerRequest")
    void 재시도는_앞서_선점한_자리로_같은_메시지를_다시_발행한다() {
        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.replayed(SLOT));
        when(publisher.publish(any())).thenReturn(PublishOutcome.ACKED);

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ISSUED);
        verify(publisher).publish(new CouponIssuedEvent(COUPON, U, SLOT, REQUEST));
    }

    @Test
    @TlaInvariant("TopicOnlyReserved")
    void 재시도의_발행이_확실히_실패해도_앞선_요청이_발행했을_수_있어_보상하지_않는다() {
        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.replayed(SLOT));
        when(publisher.publish(any())).thenReturn(PublishOutcome.DEFINITE_FAILURE);

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.PUBLISH_PENDING);
        verify(reservations, never()).publishFailCompensate(anyLong(), anyString(), anyInt(), anyString());
    }

    @Test
    @TlaInvariant("TopicOnlyReserved")
    void 처리하는_사이_재시도가_자리를_재사용했으면_FAILED_가_아니라_PUBLISH_PENDING_이다() {
        when(publisher.publish(any())).thenReturn(PublishOutcome.DEFINITE_FAILURE);
        when(reservations.publishFailCompensate(COUPON, U, SLOT, REQUEST)).thenReturn(false);

        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.PUBLISH_PENDING);
    }

    @Test
    @TlaInvariant("ExistingResultReturned")
    void 이미_발급된_요청의_재시도는_어떤_경우에도_ISSUED_다() {
        when(issuedResults.isIssued(COUPON, U, REQUEST)).thenReturn(true);

        // Redis 가 선점 기록을 잃어 거절되는 경우
        for (Reservation rejected : java.util.List.of(Reservation.SOLD_OUT, Reservation.MEMBER_LIMIT,
                Reservation.NOT_ELIGIBLE, Reservation.CLOSED, Reservation.PAUSED, Reservation.ENDED)) {
            when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(rejected);
            assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ISSUED);
        }
        // Kafka 가 멈춘 경우
        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.replayed(SLOT));
        when(publisher.publish(any())).thenReturn(PublishOutcome.AMBIGUOUS_FAILURE);
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ISSUED);
        // Redis 나 member-api 가 멈춘 경우
        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true))
                .thenThrow(new org.springframework.dao.DataAccessResourceFailureException("redis down"));
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ISSUED);
        when(memberClient.checkMember(U)).thenThrow(new MemberApiUnavailableException(null));
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ISSUED);
        when(memberClient.checkMember(anyString())).thenReturn(Optional.empty());
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ISSUED);
    }

    @Test
    @TlaInvariant("IssuedNeverDenied")
    void 발급_여부를_확인하지_못하면_거절하지_않는다() {
        when(issuedResults.isIssued(COUPON, U, REQUEST)).thenThrow(new ResultUnavailableException(null));
        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.SOLD_OUT);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> service.issue(COUPON, U, REQUEST))
                .isInstanceOf(ResultUnavailableException.class);

        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.replayed(SLOT));
        when(publisher.publish(any())).thenReturn(PublishOutcome.AMBIGUOUS_FAILURE);
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.PUBLISH_PENDING);

        when(memberClient.checkMember(U)).thenThrow(new MemberApiUnavailableException(null)); // 원래 장애를 알린다
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> service.issue(COUPON, U, REQUEST))
                .isInstanceOf(MemberApiUnavailableException.class);
    }

    @Test
    @TlaInvariant("IssuedAnswerTrue")
    void 발급에_성공한_요청은_DB_를_조회하지_않고_발급되지_않은_요청은_원래_답을_받는다() {
        when(publisher.publish(any())).thenReturn(PublishOutcome.ACKED);
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.ISSUED);
        verify(issuedResults, never()).isIssued(anyLong(), anyString(), anyString());

        when(reservations.reserveAtomic(CAMPAIGN, U, REQUEST, true)).thenReturn(Reservation.SOLD_OUT);
        assertThat(service.issue(COUPON, U, REQUEST)).isEqualTo(IssueResult.SOLD_OUT);
    }

    @Test
    void IssueProcess_는_명세에_없는_전이를_거부한다() {
        IssueProcess s = IssueProcess.request(COUPON, U, REQUEST);
        assertThat(s.pc()).isEqualTo(Phase.CHECK_MEMBER);
        assertThat(s.pc().tlaValue()).isEqualTo("checkMember");

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> s.toPublish(SLOT, false))
                .isInstanceOf(IllegalStateException.class);

        s.toReserve(true);
        s.toPublish(SLOT, false);
        assertThat(s.reqSlot()).isEqualTo(SLOT);
        s.recordAmbiguousFailure();
        assertThat(s.publishAttempts()).isEqualTo(1);

        s.finish();
        assertThat(s.pc()).isEqualTo(Phase.IDLE);
        assertThat(s.req()).isNull();
        assertThat(s.reqId()).isNull();
        assertThat(s.mayBePublished()).isFalse();
        assertThat(s.reqSlot()).isZero();
        assertThat(s.publishAttempts()).isZero();
    }
}
