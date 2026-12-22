package com.coupon.couponapi.web;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.coupon.couponapi.campaign.CampaignClient;
import com.coupon.couponapi.campaign.CampaignClient.CampaignApiUnavailableException;
import com.coupon.couponapi.campaign.CampaignClient.CampaignNotFoundException;
import com.coupon.couponapi.campaign.CampaignClient.CampaignNotStartedException;
import com.coupon.couponapi.issue.CouponIssueService;
import com.coupon.couponapi.issue.IssueResult;
import com.coupon.couponapi.issue.IssuedResultClient.ResultUnavailableException;
import com.coupon.couponapi.member.MemberClient.MemberApiUnavailableException;
import com.coupon.couponapi.reservation.CouponReservationRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(CouponIssueController.class)
class CouponIssueControllerTest {

    @Autowired
    MockMvc mvc;

    @MockitoBean
    CampaignClient campaignClient;

    @MockitoBean
    CouponIssueService issueService;

    @MockitoBean
    CouponReservationRepository reservations;

    @Test
    void 결과별_HTTP_상태() throws Exception {
        expect(IssueResult.ISSUED, 202);
        expect(IssueResult.PUBLISH_PENDING, 202);
        expect(IssueResult.NOT_MEMBER, 403);
        expect(IssueResult.NOT_ELIGIBLE, 403);
        expect(IssueResult.NOT_OPEN, 409);
        expect(IssueResult.CLOSED, 409);
        expect(IssueResult.PAUSED, 409);
        expect(IssueResult.ENDED, 409);
        expect(IssueResult.MEMBER_LIMIT, 409);
        expect(IssueResult.SOLD_OUT, 409);
        expect(IssueResult.FAILED, 503);
    }

    @Test
    void member_api_장애는_503() throws Exception {
        when(issueService.issue(anyLong(), anyString(), anyString()))
                .thenThrow(new MemberApiUnavailableException(new RuntimeException("down")));
        issue().andExpect(status().isServiceUnavailable());
    }

    @Test
    void 발급_여부를_확인하지_못하면_503() throws Exception {
        when(issueService.issue(anyLong(), anyString(), anyString())).thenThrow(new ResultUnavailableException(null));
        issue().andExpect(status().isServiceUnavailable());
    }

    @Test
    void 진행_중이_아닌_캠페인() throws Exception {
        when(issueService.issue(anyLong(), anyString(), anyString())).thenThrow(new CampaignNotFoundException(1L));
        issue().andExpect(status().isNotFound());
        org.mockito.Mockito.reset(issueService);
        when(issueService.issue(anyLong(), anyString(), anyString())).thenThrow(new CampaignNotStartedException(1L));
        issue().andExpect(status().isConflict());
        org.mockito.Mockito.reset(issueService);
        when(issueService.issue(anyLong(), anyString(), anyString())).thenThrow(new CampaignApiUnavailableException(null));
        issue().andExpect(status().isServiceUnavailable());
    }

    @Test
    void userId_가_없으면_400() throws Exception {
        mvc.perform(post("/api/coupons/1/issue").contentType(MediaType.APPLICATION_JSON).content("{\"requestId\":\"r1\"}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void requestId_가_없으면_400() throws Exception {
        mvc.perform(post("/api/coupons/1/issue").contentType(MediaType.APPLICATION_JSON)
                .content("{\"userId\":\"u1\"}")).andExpect(status().isBadRequest());
    }

    private void expect(IssueResult result, int httpStatus) throws Exception {
        when(issueService.issue(anyLong(), anyString(), anyString())).thenReturn(result);
        issue().andExpect(status().is(httpStatus)).andExpect(jsonPath("$.result").value(result.name()));
    }

    private org.springframework.test.web.servlet.ResultActions issue() throws Exception {
        return mvc.perform(post("/api/coupons/1/issue").contentType(MediaType.APPLICATION_JSON)
                .content("{\"userId\":\"u1\",\"requestId\":\"r1\"}"));
    }
}
