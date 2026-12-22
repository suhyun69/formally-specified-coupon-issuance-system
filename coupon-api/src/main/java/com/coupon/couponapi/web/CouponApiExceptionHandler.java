package com.coupon.couponapi.web;

import com.coupon.couponapi.campaign.CampaignClient.CampaignApiUnavailableException;
import com.coupon.couponapi.campaign.CampaignClient.CampaignNotFoundException;
import com.coupon.couponapi.campaign.CampaignClient.CampaignNotStartedException;
import com.coupon.couponapi.issue.IssuedResultClient.ResultUnavailableException;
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

    /** 거절해도 되는지 확인하지 못했다. 이미 발급된 요청일 수 있으므로 거절하지 않고 재시도하게 한다 (R08). */
    @ExceptionHandler(ResultUnavailableException.class)
    public ProblemDetail resultUnavailable(ResultUnavailableException e) {
        log.warn("발급 결과 조회 실패", e);
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                "발급 여부를 확인할 수 없습니다. 같은 requestId 로 다시 시도하세요");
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
