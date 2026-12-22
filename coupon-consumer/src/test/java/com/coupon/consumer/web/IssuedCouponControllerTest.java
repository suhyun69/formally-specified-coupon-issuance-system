package com.coupon.consumer.web;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.coupon.consumer.domain.CampaignRepository;
import com.coupon.consumer.domain.IssuedCouponRepository;
import com.coupon.consumer.domain.OutboxRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(IssuedCouponController.class)
class IssuedCouponControllerTest {

    @Autowired
    MockMvc mvc;

    @MockitoBean
    IssuedCouponRepository repository;

    @MockitoBean
    CampaignRepository campaignRepository;

    @MockitoBean
    OutboxRepository outbox;

    @Test
    void 요청으로_발급된_쿠폰이_있는지_답한다() throws Exception {
        when(repository.existsByCouponIdAndMemberIdAndRequestId(1L, "u/1", "r1")).thenReturn(true);

        mvc.perform(get("/api/issued-coupons/1/issued").param("memberId", "u/1").param("requestId", "r1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.issued").value(true));
        mvc.perform(get("/api/issued-coupons/1/issued").param("memberId", "u/1").param("requestId", "r2"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.issued").value(false));
        mvc.perform(get("/api/issued-coupons/1/issued").param("memberId", "u/1"))
                .andExpect(status().isBadRequest());
    }
}
