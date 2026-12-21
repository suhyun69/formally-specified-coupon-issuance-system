package com.coupon.consumer.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.coupon.common.tla.TlaInvariant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.dao.DataIntegrityViolationException;

@DataJpaTest
class IssuedCouponRepositoryTest {

    @Autowired
    IssuedCouponRepository repository;

    @Test
    @TlaInvariant("NoDuplicateIssuance")
    void 같은_쿠폰을_같은_회원에게_두_번_저장할_수_없다() {
        repository.saveAndFlush(new IssuedCoupon(1L, "u1"));

        assertThatThrownBy(() -> repository.saveAndFlush(new IssuedCoupon(1L, "u1")))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void 다른_쿠폰이면_같은_회원도_저장할_수_있다() {
        repository.saveAndFlush(new IssuedCoupon(1L, "u2"));
        repository.saveAndFlush(new IssuedCoupon(2L, "u2"));

        assertThat(repository.countByCouponId(1L)).isEqualTo(1);
        assertThat(repository.countByCouponId(2L)).isEqualTo(1);
        assertThat(repository.existsByCouponIdAndMemberId(2L, "u2")).isTrue();
    }
}
