package com.coupon.consumer.domain;

import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import java.time.Instant;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface CampaignRepository extends JpaRepository<Campaign, Long> {

    /**
     * 명세 R04 의 TakeQuantity(수량 차감). R01 에서는 ConsumeAndInsert 의 "DbLimitGuard /\ dbCount >= Limit" 판정이다.
     * 쿠폰을 넣은 트랜잭션 안에서만 불러야 한다.
     * 조건과 증가가 UPDATE 한 문장이라 DB 행 잠금 아래에서 원자적으로 실행된다.
     *
     * @return 1 이면 자리가 있어 issued 를 올림, 0 이면 한도에 닿음
     */
    @TlaAction("TakeQuantity")
    @TlaConstant(value = "DbLimitGuard", modelValue = "TRUE")
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update Campaign c set c.issued = c.issued + 1 "
            + "where c.couponId = :couponId and c.issued < c.totalLimit")
    int incrementIfAvailable(@Param("couponId") long couponId);

    /**
     * 시작하지 않은 캠페인의 한도만 바꾼다. 시작 여부 확인과 변경이 UPDATE 한 문장이라,
     * start 와 동시에 실행돼도 시작한 뒤에 한도가 바뀌는 일은 없다.
     *
     * @return 0 이면 캠페인이 없거나 이미 시작함
     */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update Campaign c set c.totalLimit = :totalLimit, c.perMemberLimit = :perMemberLimit "
            + "where c.couponId = :couponId and c.startedAt is null")
    int changeLimitsIfNotStarted(@Param("couponId") long couponId, @Param("totalLimit") long totalLimit,
                                 @Param("perMemberLimit") int perMemberLimit);

    /** 시작하지 않은 캠페인의 대상 등급만 바꾼다. @return 0 이면 캠페인이 없거나 이미 시작함 */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update Campaign c set c.eligibleGrades = :eligibleGrades "
            + "where c.couponId = :couponId and c.startedAt is null")
    int changeEligibleGradesIfNotStarted(@Param("couponId") long couponId,
                                         @Param("eligibleGrades") String eligibleGrades);

    /** 시작하지 않은 캠페인의 발급 기간만 바꾼다. @return 0 이면 캠페인이 없거나 이미 시작함 */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update Campaign c set c.opensAt = :opensAt, c.closesAt = :closesAt "
            + "where c.couponId = :couponId and c.startedAt is null")
    int changePeriodIfNotStarted(@Param("couponId") long couponId, @Param("opensAt") Instant opensAt,
                                 @Param("closesAt") Instant closesAt);

    @Query("select c.couponId from Campaign c where c.startedAt is not null order by c.couponId")
    List<Long> findStartedCouponIds();

    /** @return 0 이면 캠페인이 없거나 이미 시작함 */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update Campaign c set c.startedAt = :now where c.couponId = :couponId and c.startedAt is null")
    int startIfNotStarted(@Param("couponId") long couponId, @Param("now") Instant now);

    /** 진행 중인 캠페인만 중지한다. @return 0 이면 캠페인이 없거나, 시작 전이거나, 이미 멈춤 */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update Campaign c set c.state = com.coupon.common.campaign.CampaignState.PAUSED, c.stoppedAt = :now "
            + "where c.couponId = :couponId and c.startedAt is not null "
            + "and (c.state is null or c.state = com.coupon.common.campaign.CampaignState.ACTIVE)")
    int pauseIfActive(@Param("couponId") long couponId, @Param("now") Instant now);

    /** 중지된 캠페인만 재개한다. 종료한 캠페인은 재개하지 않는다. */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update Campaign c set c.state = com.coupon.common.campaign.CampaignState.ACTIVE "
            + "where c.couponId = :couponId and c.state = com.coupon.common.campaign.CampaignState.PAUSED")
    int resumeIfPaused(@Param("couponId") long couponId);

    /** 시작한 캠페인을 종료한다. 이미 중지돼 있었으면 멈춘 시각은 그대로 둔다. */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update Campaign c set c.stoppedAt = case when c.state = com.coupon.common.campaign.CampaignState.PAUSED "
            + "then c.stoppedAt else :now end, c.state = com.coupon.common.campaign.CampaignState.ENDED "
            + "where c.couponId = :couponId and c.startedAt is not null "
            + "and (c.state is null or c.state <> com.coupon.common.campaign.CampaignState.ENDED)")
    int endIfNotEnded(@Param("couponId") long couponId, @Param("now") Instant now);
}
