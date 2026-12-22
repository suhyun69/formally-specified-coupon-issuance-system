package com.coupon.consumer.consume;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.reset;

import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaInvariant;
import com.coupon.consumer.campaign.CampaignService;
import com.coupon.consumer.domain.CampaignRepository;
import com.coupon.consumer.domain.IssuedCouponRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.InvocationOnMock;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * 명세 R04: 발급 트랜잭션이 어느 단계에서 실패해도 수량 차감(campaign.issued)과 쿠폰 생성(issued_coupon)이
 * 함께 반영되거나 함께 취소되는지 실제 DB 트랜잭션으로 확인한다.
 */
@DataJpaTest
@Import({IssuedCouponWriter.class, CampaignService.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class IssueAtomicityTest {

    @Autowired
    IssuedCouponWriter writer;

    @Autowired
    CampaignService campaignService;

    @Autowired
    IssuedCouponRepository coupons;

    @Autowired
    JdbcTemplate jdbc;

    @MockitoSpyBean
    CampaignRepository campaigns;

    @AfterEach
    void resetSpy() {
        reset(campaigns);
    }

    @Test
    @TlaInvariant({"QuantityMatchesCoupons", "IssueAllOrNothing", "CouponHasEvent"})
    void 쿠폰을_넣은_뒤_수량_차감이_실패하면_쿠폰도_남지_않는다() {
        start(1L, 10);
        doAnswer(invocation -> {
            assertThat(coupons.countByCouponId(1L)).isEqualTo(1); // 트랜잭션 안에서는 이미 INSERT 된 상태
            throw new IllegalStateException("수량 차감 실패 흉내");
        }).when(campaigns).incrementIfAvailable(1L);

        assertRolledBackThenRetried(1L);
    }

    @Test
    @TlaInvariant({"QuantityMatchesCoupons", "IssueAllOrNothing", "CouponHasEvent"})
    void 두_문장이_끝난_뒤_커밋_전에_실패해도_둘_다_취소된다() {
        start(2L, 10);
        doAnswer(invocation -> {
            int updated = takeQuantity(invocation);
            assertThat(updated).isEqualTo(1);
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void beforeCommit(boolean readOnly) {
                    throw new IllegalStateException("커밋 실패 흉내");
                }
            });
            return updated;
        }).when(campaigns).incrementIfAvailable(2L);

        assertRolledBackThenRetried(2L);
    }

    @Test
    @TlaInvariant({"QuantityMatchesCoupons", "NoOverIssuance"})
    void 남은_수량이_없으면_쿠폰도_생기지_않는다() {
        start(3L, 1);
        writer.insert(event(3L, 1));

        assertThatThrownBy(() -> writer.insert(event(3L, 2))).isInstanceOf(DbLimitReachedException.class);

        assertCounts(3L, 1);
        assertThat(coupons.countByCouponIdAndMemberId(3L, "user-2")).isZero();
    }

    @Test
    @TlaInvariant({"QuantityMatchesCoupons", "IssueAllOrNothing", "NoOverIssuance"})
    void 동시에_처리하며_중간에_실패해도_수량과_쿠폰_수는_언제_봐도_같다() throws Exception {
        long coupon = 4L;
        start(coupon, 200);
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger failures = new AtomicInteger();
        doAnswer(invocation -> {
            int n = calls.incrementAndGet();
            if (n % 5 == 0) {
                failures.incrementAndGet();
                throw new IllegalStateException("수량 차감 전 실패");
            }
            int updated = takeQuantity(invocation);
            if (n % 7 == 0) {
                failures.incrementAndGet();
                throw new IllegalStateException("수량 차감 후 실패");
            }
            return updated;
        }).when(campaigns).incrementIfAvailable(anyLong());

        AtomicBoolean done = new AtomicBoolean();
        ExecutorService pool = Executors.newFixedThreadPool(9);
        try {
            // 처리하는 동안 두 값을 한 SQL 로 계속 읽는다. 커밋된 상태에서는 늘 같아야 한다.
            Future<Integer> observer = pool.submit(() -> {
                int observations = 0;
                while (!done.get()) {
                    assertThat(difference(coupon)).isZero();
                    observations++;
                }
                return observations;
            });
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int i = 1; i <= 300; i++) {
                CouponIssuedEvent event = event(coupon, i);
                tasks.add(() -> {
                    insertWithRedelivery(event);
                    return null;
                });
            }
            try {
                for (Future<Void> f : pool.invokeAll(tasks)) {
                    f.get();
                }
            } finally {
                done.set(true);
            }
            assertThat(observer.get()).isPositive();
        } finally {
            pool.shutdown();
        }

        assertThat(failures.get()).isPositive();
        assertCounts(coupon, 200);
    }

    /** 실제 수량 차감을 실행한다. 인터페이스 메서드라 callRealMethod 대신 스파이의 기본 동작(원본에 위임)을 쓴다. */
    private int takeQuantity(InvocationOnMock invocation) throws Throwable {
        return (int) mockingDetails(campaigns).getMockCreationSettings().getDefaultAnswer().answer(invocation);
    }

    /** Kafka 처럼, 결과가 정해질 때까지 같은 이벤트를 다시 처리한다. */
    private void insertWithRedelivery(CouponIssuedEvent event) {
        while (true) {
            try {
                writer.insert(event);
                return;
            } catch (DbLimitReachedException e) {
                return;
            } catch (IllegalStateException e) {
                // 흉내 낸 장애. 다시 처리한다.
            }
        }
    }

    private void assertRolledBackThenRetried(long coupon) {
        assertThatThrownBy(() -> writer.insert(event(coupon, 1))).isInstanceOf(IllegalStateException.class);
        assertCounts(coupon, 0);

        reset(campaigns);
        writer.insert(event(coupon, 1)); // 재전달
        assertCounts(coupon, 1);
    }

    private void assertCounts(long coupon, long expected) {
        assertThat(coupons.countByCouponId(coupon)).isEqualTo(expected);
        assertThat(difference(coupon)).isZero();
        // R10: 릴레이가 없는 테스트이므로 쿠폰마다 outbox 에 이벤트가 하나씩 남아 있어야 한다
        assertThat(jdbc.queryForObject("""
                select count(*) from issued_event_outbox o join issued_coupon i on i.id = o.issued_coupon_id
                where i.coupon_id = ?""", Long.class, coupon)).isEqualTo(expected);
        assertThat(jdbc.queryForObject("""
                select count(*) from issued_event_outbox o
                where not exists (select 1 from issued_coupon i where i.id = o.issued_coupon_id)""", Long.class)).isZero();
    }

    private long difference(long coupon) {
        return jdbc.queryForObject("""
                select c.issued - (select count(*) from issued_coupon i where i.coupon_id = c.coupon_id)
                from campaign c where c.coupon_id = ?""", Long.class, coupon);
    }

    private void start(long coupon, long totalLimit) {
        campaignService.create(coupon, "campaign-" + coupon, totalLimit, 1, MemberGrade.ALL, IssuePeriod.ALWAYS);
        campaignService.start(coupon);
    }

    private static CouponIssuedEvent event(long coupon, int user) {
        return new CouponIssuedEvent(coupon, "user-" + user, 1, "r1");
    }
}
