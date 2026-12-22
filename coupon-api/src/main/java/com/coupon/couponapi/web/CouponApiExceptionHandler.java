package com.coupon.couponapi.web;

import com.coupon.couponapi.campaign.CampaignClient.CampaignApiUnavailableException;
import com.coupon.couponapi.campaign.CampaignClient.CampaignNotFoundException;
import com.coupon.couponapi.campaign.CampaignClient.CampaignNotStartedException;
import com.coupon.couponapi.member.MemberClient.MemberApiUnavailableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * 처리 도중 외부 시스템 오류로 끝나는 경우. 명세에서는 ServerCrash(s) 와 같은 효과다:
 * 진행 중이던 선점은 보상하지 않으므로 덜 발급될 수는 있어도 더 발급되지는 않는다.
 */
@RestControllerAdvice
public class CouponApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(CouponApiExceptionHandler.class);

    @ExceptionHandler(CampaignNotFoundException.class)
    public ProblemDetail campaignNotFound(CampaignNotFoundException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(CampaignNotStartedException.class)
    public ProblemDetail campaignNotStarted(CampaignNotStartedException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(CampaignApiUnavailableException.class)
    public ProblemDetail campaignApiUnavailable(CampaignApiUnavailableException e) {
        log.warn("캠페인 조회 실패", e);
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "캠페인 정보를 확인할 수 없습니다");
    }

    @ExceptionHandler(MemberApiUnavailableException.class)
    public ProblemDetail memberApiUnavailable(MemberApiUnavailableException e) {
        log.warn("member-api 호출 실패", e);
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "회원 확인을 할 수 없습니다");
    }

    @ExceptionHandler(DataAccessException.class)
    public ProblemDetail redisUnavailable(DataAccessException e) {
        log.warn("Redis 호출 실패", e);
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "쿠폰 선점을 처리할 수 없습니다");
    }
}
