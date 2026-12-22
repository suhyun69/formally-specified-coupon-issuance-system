package com.coupon.consumer.campaign;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.coupon.common.campaign.CampaignState;
import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaInvariant;
import com.coupon.consumer.campaign.CampaignService.CampaignConflictException;
import com.coupon.consumer.campaign.CampaignService.CampaignNotFoundException;
import com.coupon.consumer.domain.Campaign;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.context.annotation.Import;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** 진행 중인 캠페인의 한도는 바뀌지 않는다. 명세가 한도를 상수로 두는 전제다. */
@DataJpaTest
@Import(CampaignService.class)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class CampaignServiceTest {

    @Autowired
    CampaignService service;

    @Test
    void 시작_전에는_한도를_바꿀_수_있고_시작한_뒤에는_바꿀_수_없다() {
        service.create(1L, "c", 100, 1, MemberGrade.ALL, IssuePeriod.ALWAYS);
        assertThat(service.changeLimits(1L, 200, 2).getTotalLimit()).isEqualTo(200);

        assertThat(service.start(1L).isStarted()).isTrue();

        assertThatThrownBy(() -> service.changeLimits(1L, 300, 3)).isInstanceOf(CampaignConflictException.class);
        Campaign campaign = service.get(1L);
        assertThat(campaign.getTotalLimit()).isEqualTo(200);
        assertThat(campaign.getPerMemberLimit()).isEqualTo(2);
    }

    @Test
    void 대상_등급도_시작_전에만_바꿀_수_있다() {
        service.create(3L, "c", 100, 1, MemberGrade.ALL, IssuePeriod.ALWAYS);
        assertThat(service.get(3L).getEligibleGrades()).isEqualTo(MemberGrade.ALL);
        service.changeEligibleGrades(3L, Set.of(MemberGrade.VIP, MemberGrade.GOLD));
        service.start(3L);

        assertThatThrownBy(() -> service.changeEligibleGrades(3L, MemberGrade.ALL))
                .isInstanceOf(CampaignConflictException.class);
        assertThat(service.get(3L).getEligibleGrades()).containsExactlyInAnyOrder(MemberGrade.GOLD, MemberGrade.VIP);
        assertThatThrownBy(() -> service.changeEligibleGrades(404L, MemberGrade.ALL))
                .isInstanceOf(CampaignNotFoundException.class);
    }

    @Test
    void 발급_기간도_시작_전에만_바꿀_수_있다() {
        Instant opensAt = Instant.parse("2026-12-24T00:00:00.123456Z");
        IssuePeriod period = new IssuePeriod(opensAt, opensAt.plusSeconds(60));
        service.create(4L, "c", 100, 1, MemberGrade.ALL, IssuePeriod.ALWAYS);
        assertThat(service.get(4L).getPeriod()).isEqualTo(IssuePeriod.ALWAYS);
        service.changePeriod(4L, period);
        service.start(4L);

        assertThatThrownBy(() -> service.changePeriod(4L, IssuePeriod.ALWAYS))
                .isInstanceOf(CampaignConflictException.class);
        assertThat(service.get(4L).getPeriod()).isEqualTo(period);
        assertThatThrownBy(() -> service.changePeriod(404L, period)).isInstanceOf(CampaignNotFoundException.class);
    }

    @Test
    @TlaInvariant("EndedIsFinal")
    void 중지와_재개와_종료() {
        service.create(5L, "c", 100, 1, MemberGrade.ALL, IssuePeriod.ALWAYS);
        assertThatThrownBy(() -> service.pause(5L)).isInstanceOf(CampaignConflictException.class); // 시작 전
        assertThatThrownBy(() -> service.end(5L)).isInstanceOf(CampaignConflictException.class);
        assertThat(service.start(5L).getState()).isEqualTo(CampaignState.ACTIVE);

        Campaign paused = service.pause(5L);
        assertThat(paused.getState()).isEqualTo(CampaignState.PAUSED);
        assertThat(service.pause(5L).getStoppedAt()).isEqualTo(paused.getStoppedAt());
        assertThat(service.start(5L).getState()).isEqualTo(CampaignState.PAUSED); // start 는 재개가 아니다
        assertThat(service.resume(5L).getState()).isEqualTo(CampaignState.ACTIVE);

        Instant stoppedAt = service.pause(5L).getStoppedAt();
        assertThat(stoppedAt).isAfter(paused.getStoppedAt());
        assertThat(service.end(5L).getStoppedAt()).isEqualTo(stoppedAt); // 멈춰 있었으므로 그대로
        assertThat(service.end(5L).getState()).isEqualTo(CampaignState.ENDED);

        assertThatThrownBy(() -> service.resume(5L)).isInstanceOf(CampaignConflictException.class);
        assertThatThrownBy(() -> service.pause(5L)).isInstanceOf(CampaignConflictException.class);
        assertThat(service.start(5L).getState()).isEqualTo(CampaignState.ENDED);
        assertThat(service.startedCouponIds()).contains(5L); // 남은 선점을 계속 복구한다
        assertThatThrownBy(() -> service.pause(404L)).isInstanceOf(CampaignNotFoundException.class);
    }

    @Test
    void 진행_중에_바로_종료하면_멈춘_시각이_남는다() {
        service.create(6L, "c", 100, 1, MemberGrade.ALL, IssuePeriod.ALWAYS);
        service.start(6L);
        assertThat(service.end(6L).getStoppedAt()).isNotNull();
    }

    @Test
    void 시작과_한도_변경이_동시에_일어나도_시작할_때의_한도가_유지된다() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (long id = 1_000; id < 1_100; id++) {
                long couponId = id;
                service.create(couponId, "c", 100, 1, MemberGrade.ALL, IssuePeriod.ALWAYS);
                Future<?> change = pool.submit(() -> {
                    try {
                        for (int i = 1; i <= 20; i++) {
                            service.changeLimits(couponId, 100 + i, 1 + i);
                        }
                    } catch (CampaignConflictException alreadyStarted) {
                        // 시작한 뒤의 변경은 거절된다
                    }
                });
                Campaign started = pool.submit(() -> service.start(couponId)).get();
                change.get();

                Campaign after = service.get(couponId);
                assertThat(after.getTotalLimit()).isEqualTo(started.getTotalLimit());
                assertThat(after.getPerMemberLimit()).isEqualTo(started.getPerMemberLimit());
            }
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void 같은_id_로_다시_만들면_기존_캠페인을_덮어쓰지_않는다() {
        service.create(2L, "first", 100, 1, MemberGrade.ALL, IssuePeriod.ALWAYS);
        assertThatThrownBy(() -> service.create(2L, "second", 5, 5, MemberGrade.ALL, IssuePeriod.ALWAYS)).isInstanceOf(CampaignConflictException.class);
        assertThat(service.get(2L).getName()).isEqualTo("first");
    }

    @Test
    void 없는_캠페인() {
        assertThatThrownBy(() -> service.get(404L)).isInstanceOf(CampaignNotFoundException.class);
        assertThatThrownBy(() -> service.start(404L)).isInstanceOf(CampaignNotFoundException.class);
        assertThatThrownBy(() -> service.changeLimits(404L, 1, 1)).isInstanceOf(CampaignNotFoundException.class);
    }
}
