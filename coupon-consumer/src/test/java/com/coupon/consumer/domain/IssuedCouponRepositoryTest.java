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
    @TlaInvariant({"NoDuplicateIssuance", "NoDuplicateSlot"})
    void 같은_회원의_같은_자리를_두_번_저장할_수_없다() {
        repository.saveAndFlush(new IssuedCoupon(1L, "u1", 1));

        assertThatThrownBy(() -> repository.saveAndFlush(new IssuedCoupon(1L, "u1", 1)))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void 다른_쿠폰이면_같은_회원도_저장할_수_있다() {
        repository.saveAndFlush(new IssuedCoupon(1L, "u2", 1));
        repository.saveAndFlush(new IssuedCoupon(2L, "u2", 1));

        assertThat(repository.countByCouponId(1L)).isEqualTo(1);
        assertThat(repository.countByCouponId(2L)).isEqualTo(1);
        assertThat(repository.existsByCouponIdAndMemberIdAndSlot(2L, "u2", 1)).isTrue();
    }

    @Test
    void 같은_회원도_자리가_다르면_저장하고_회원별로_센다() {
        repository.saveAndFlush(new IssuedCoupon(1L, "u3", 1));
        repository.saveAndFlush(new IssuedCoupon(1L, "u3", 2));
        repository.saveAndFlush(new IssuedCoupon(1L, "u4", 1));

        assertThat(repository.countByCouponIdAndMemberId(1L, "u3")).isEqualTo(2);
        assertThat(repository.countByCouponIdAndMemberId(1L, "u4")).isEqualTo(1);
    }
}
