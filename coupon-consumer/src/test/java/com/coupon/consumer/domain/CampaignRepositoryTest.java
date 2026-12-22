package com.coupon.consumer.domain;

import static org.assertj.core.api.Assertions.assertThat;

import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaInvariant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;

@DataJpaTest
class CampaignRepositoryTest {

    @Autowired
    CampaignRepository repository;

    @Test
    @TlaInvariant("NoOverIssuance")
    void 조건부_UPDATE_는_한도에서_멈춘다() {
        repository.saveAndFlush(new Campaign(1L, "c", 3, 1, MemberGrade.ALL, IssuePeriod.ALWAYS));

        assertThat(repository.incrementIfAvailable(1L)).isEqualTo(1);
        assertThat(repository.incrementIfAvailable(1L)).isEqualTo(1);
        assertThat(repository.incrementIfAvailable(1L)).isEqualTo(1);
        assertThat(repository.incrementIfAvailable(1L)).isZero();
        assertThat(repository.incrementIfAvailable(1L)).isZero();

        assertThat(repository.findById(1L)).get().extracting(Campaign::getIssued).isEqualTo(3L);
    }

    @Test
    void 행이_없는_쿠폰은_갱신하지_않는다() {
        assertThat(repository.incrementIfAvailable(999L)).isZero();
    }
}
