package com.coupon.consumer.web;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.member.MemberGrade;
import com.coupon.consumer.campaign.CampaignService;
import com.coupon.consumer.campaign.CampaignService.CampaignConflictException;
import com.coupon.consumer.campaign.CampaignService.CampaignNotFoundException;
import com.coupon.consumer.campaign.CampaignStopper;
import com.coupon.consumer.domain.Campaign;
import java.time.Instant;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(CampaignController.class)
class CampaignControllerTest {

    @Autowired
    MockMvc mvc;

    @MockitoBean
    CampaignService service;

    @MockitoBean
    CampaignStopper stopper;

    @Test
    void 캠페인을_만든다() throws Exception {
        when(service.create(1L, "봄 쿠폰", 100, 2, MemberGrade.ALL, IssuePeriod.ALWAYS)).thenReturn(new Campaign(1L, "봄 쿠폰", 100, 2, MemberGrade.ALL, IssuePeriod.ALWAYS));
        create("{\"couponId\":1,\"name\":\"봄 쿠폰\",\"totalLimit\":100,\"perMemberLimit\":2}", 201); // 대상 등급을 생략하면 모든 등급

        when(service.create(2L, "VIP", 100, 2, Set.of(MemberGrade.VIP), IssuePeriod.ALWAYS))
                .thenReturn(new Campaign(2L, "VIP", 100, 2, Set.of(MemberGrade.VIP), IssuePeriod.ALWAYS));
        create("{\"couponId\":2,\"name\":\"VIP\",\"totalLimit\":100,\"perMemberLimit\":2,\"eligibleGrades\":[\"VIP\"]}", 201);
    }

    @Test
    void 잘못된_한도는_400() throws Exception {
        create("{\"couponId\":1,\"name\":\"c\",\"totalLimit\":0,\"perMemberLimit\":1}", 400);
        create("{\"couponId\":1,\"name\":\"c\",\"totalLimit\":10,\"perMemberLimit\":0}", 400);
        create("{\"couponId\":1,\"name\":\"c\",\"totalLimit\":10,\"perMemberLimit\":101}", 400);
        create("{\"couponId\":1,\"name\":\"c\",\"totalLimit\":10}", 400);
    }

    @Test
    void 잘못된_대상_등급은_400() throws Exception {
        for (String grades : java.util.List.of("[]", "[null]", "[\"PLATINUM\"]")) {
            create("{\"couponId\":1,\"name\":\"c\",\"totalLimit\":10,\"perMemberLimit\":1,\"eligibleGrades\":" + grades + "}", 400);
            mvc.perform(put("/api/campaigns/1/eligible-grades").contentType(MediaType.APPLICATION_JSON)
                            .content("{\"eligibleGrades\":" + grades + "}"))
                    .andExpect(status().isBadRequest());
        }
    }

    @Test
    void 발급_기간을_정하고_잘못된_기간은_400() throws Exception {
        IssuePeriod period = new IssuePeriod(Instant.parse("2026-12-24T00:00:00Z"), null);
        when(service.create(3L, "c", 10, 1, MemberGrade.ALL, period))
                .thenReturn(new Campaign(3L, "c", 10, 1, MemberGrade.ALL, period));
        mvc.perform(post("/api/campaigns").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"couponId\":3,\"name\":\"c\",\"totalLimit\":10,\"perMemberLimit\":1,"
                                + "\"period\":{\"opensAt\":\"2026-12-24T09:00:00+09:00\"}}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.period.opensAt").value("2026-12-24T00:00:00Z"));

        for (String bad : java.util.List.of(
                "{\"opensAt\":\"2026-12-25T00:00:00Z\",\"closesAt\":\"2026-12-24T00:00:00Z\"}",
                "{\"opensAt\":\"2026-12-24T00:00:00Z\",\"closesAt\":\"2026-12-24T00:00:00Z\"}",
                "{\"closesAt\":\"2026-12-24T00:00:00\"}")) { // 시간대가 없는 시각
            create("{\"couponId\":3,\"name\":\"c\",\"totalLimit\":10,\"perMemberLimit\":1,\"period\":" + bad + "}", 400);
            mvc.perform(put("/api/campaigns/3/period").contentType(MediaType.APPLICATION_JSON).content(bad))
                    .andExpect(status().isBadRequest());
        }
    }

    @Test
    void 중지와_종료는_완전히_멈춘_뒤에_응답하고_충돌은_409() throws Exception {
        Campaign campaign = new Campaign(1L, "c", 10, 1, MemberGrade.ALL, IssuePeriod.ALWAYS);
        when(stopper.pause(1L)).thenReturn(campaign);
        when(stopper.end(1L)).thenThrow(new CampaignService.CampaignConflictException("x"));
        when(service.resume(1L)).thenThrow(new CampaignService.CampaignConflictException("x"));

        mvc.perform(post("/api/campaigns/1/pause")).andExpect(status().isOk())
                .andExpect(jsonPath("$.stateLeaseMs").value(2000))
                .andExpect(jsonPath("$.state").value(org.hamcrest.Matchers.nullValue())); // 시작 전 캠페인에는 상태가 없다
        mvc.perform(post("/api/campaigns/1/end")).andExpect(status().isConflict());
        mvc.perform(post("/api/campaigns/1/resume")).andExpect(status().isConflict());
    }

    @Test
    void 조회하면_coupon_api_가_쓰는_필드를_돌려준다() throws Exception {
        when(service.get(1L)).thenReturn(new Campaign(1L, "c", 100, 2, MemberGrade.ALL, IssuePeriod.ALWAYS));
        mvc.perform(get("/api/campaigns/1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalLimit").value(100))
                .andExpect(jsonPath("$.perMemberLimit").value(2))
                .andExpect(jsonPath("$.eligibleGrades.length()").value(4))
                .andExpect(jsonPath("$.started").value(false));
    }

    @Test
    void 없는_캠페인은_404_이미_시작한_캠페인의_한도_변경은_409() throws Exception {
        when(service.get(9L)).thenThrow(new CampaignNotFoundException(9L));
        mvc.perform(get("/api/campaigns/9")).andExpect(status().isNotFound());

        when(service.changeLimits(anyLong(), anyLong(), anyInt())).thenThrow(new CampaignConflictException("started"));
        mvc.perform(put("/api/campaigns/1/limits").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"totalLimit\":10,\"perMemberLimit\":1}"))
                .andExpect(status().isConflict());
    }

    @Test
    void 시작한_캠페인_목록을_돌려준다() throws Exception {
        when(service.startedCouponIds()).thenReturn(java.util.List.of(1L, 7L));
        mvc.perform(get("/api/campaigns/started"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0]").value(1))
                .andExpect(jsonPath("$[1]").value(7));
    }

    private void create(String body, int expected) throws Exception {
        mvc.perform(post("/api/campaigns").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().is(expected));
    }
}
