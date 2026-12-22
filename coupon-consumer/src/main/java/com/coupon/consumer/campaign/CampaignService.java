package com.coupon.consumer.campaign;

import com.coupon.common.campaign.CampaignState;
import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaAction;
import com.coupon.consumer.domain.Campaign;
import com.coupon.consumer.domain.CampaignRepository;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** 캠페인 등록, 시작 전 설정(한도, 대상 등급, 발급 기간) 변경, 시작. 시작한 캠페인의 설정은 바꿀 수 없다. */
@Service
public class CampaignService {

    private final CampaignRepository repository;

    public CampaignService(CampaignRepository repository) {
        this.repository = repository;
    }

    @Transactional
    public Campaign create(long couponId, String name, long totalLimit, int perMemberLimit,
                           Set<MemberGrade> eligibleGrades, IssuePeriod period) {
        try {
            return repository.saveAndFlush(new Campaign(couponId, name, totalLimit, perMemberLimit, eligibleGrades, period));
        } catch (DataIntegrityViolationException e) {
            throw new CampaignConflictException("이미 있는 캠페인입니다: " + couponId);
        }
    }

    @Transactional(readOnly = true)
    public Campaign get(long couponId) {
        return repository.findById(couponId).orElseThrow(() -> new CampaignNotFoundException(couponId));
    }

    @Transactional(readOnly = true)
    public List<Long> startedCouponIds() {
        return repository.findStartedCouponIds();
    }

    @Transactional
    public Campaign changeLimits(long couponId, long totalLimit, int perMemberLimit) {
        if (repository.changeLimitsIfNotStarted(couponId, totalLimit, perMemberLimit) == 0) {
            get(couponId); // 없으면 CampaignNotFoundException
            throw new CampaignConflictException("이미 시작한 캠페인의 한도는 바꿀 수 없습니다: " + couponId);
        }
        return get(couponId);
    }

    @Transactional
    public Campaign changeEligibleGrades(long couponId, Set<MemberGrade> eligibleGrades) {
        if (repository.changeEligibleGradesIfNotStarted(couponId, Campaign.toColumn(eligibleGrades)) == 0) {
            get(couponId); // 없으면 CampaignNotFoundException
            throw new CampaignConflictException("이미 시작한 캠페인의 대상 등급은 바꿀 수 없습니다: " + couponId);
        }
        return get(couponId);
    }

    @Transactional
    public Campaign changePeriod(long couponId, IssuePeriod period) {
        if (repository.changePeriodIfNotStarted(couponId, period.opensAt(), period.closesAt()) == 0) {
            get(couponId); // 없으면 CampaignNotFoundException
            throw new CampaignConflictException("이미 시작한 캠페인의 발급 기간은 바꿀 수 없습니다: " + couponId);
        }
        return get(couponId);
    }

    /** 이미 시작한 캠페인이면 아무것도 바꾸지 않는다. */
    @Transactional
    public Campaign start(long couponId) {
        repository.startIfNotStarted(couponId, Instant.now());
        return get(couponId);
    }

    /**
     * 명세 PauseCampaign. 이미 중지돼 있으면 아무것도 바꾸지 않는다.
     * 돌아온 뒤에도 coupon-api 가 잠시 더 발급할 수 있으므로, 완전히 멈추려면 {@link CampaignStopper} 를 쓴다.
     */
    @TlaAction("PauseCampaign")
    @Transactional
    public Campaign pause(long couponId) {
        repository.pauseIfActive(couponId, Instant.now());
        Campaign campaign = getStarted(couponId);
        if (campaign.getState() == CampaignState.ENDED) {
            throw new CampaignConflictException("종료한 캠페인은 중지할 수 없습니다: " + couponId);
        }
        return campaign;
    }

    /** 명세 ResumeCampaign. 이미 진행 중이면 아무것도 바꾸지 않는다. */
    @TlaAction("ResumeCampaign")
    @Transactional
    public Campaign resume(long couponId) {
        repository.resumeIfPaused(couponId);
        Campaign campaign = getStarted(couponId);
        if (campaign.getState() == CampaignState.ENDED) {
            throw new CampaignConflictException("종료한 캠페인은 재개할 수 없습니다: " + couponId);
        }
        return campaign;
    }

    /** 명세 EndCampaign. 되돌릴 수 없다. {@link #pause} 와 같이 완전히 멈추려면 {@link CampaignStopper} 를 쓴다. */
    @TlaAction("EndCampaign")
    @Transactional
    public Campaign end(long couponId) {
        repository.endIfNotEnded(couponId, Instant.now());
        return getStarted(couponId);
    }

    private Campaign getStarted(long couponId) {
        Campaign campaign = get(couponId);
        if (!campaign.isStarted()) {
            throw new CampaignConflictException("아직 시작하지 않은 캠페인입니다: " + couponId);
        }
        return campaign;
    }

    public static class CampaignNotFoundException extends RuntimeException {
        public CampaignNotFoundException(long couponId) {
            super("없는 캠페인입니다: " + couponId);
        }
    }

    public static class CampaignConflictException extends RuntimeException {
        public CampaignConflictException(String message) {
            super(message);
        }
    }
}
