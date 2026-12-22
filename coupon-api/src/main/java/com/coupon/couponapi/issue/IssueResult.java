package com.coupon.couponapi.issue;

import org.springframework.http.HttpStatus;

/** 발급 요청 결과와 명세에서 그 결과로 끝나는 액션. */
public enum IssueResult {

    /**
     * Publish(s): 선점 + 발행 성공. 같은 요청 ID 로 재시도해도 이 결과다. DB 저장은 coupon-consumer 가 비동기로 한다.
     * Redis 가 데이터를 잃은 뒤라면 DB 한도 확인(DbLimitGuard)에서 거절될 수 있다.
     */
    ISSUED(HttpStatus.ACCEPTED),
    /** CheckMember(s) 거절: req[s] \notin Members. */
    NOT_MEMBER(HttpStatus.FORBIDDEN),
    /** ReserveAtomic(s): ~eligible[s]. 회원이지만 캠페인의 대상 등급이 아님 (R05). */
    NOT_ELIGIBLE(HttpStatus.FORBIDDEN),
    /** ReserveAtomic(s): now < OpensAt. 발급 기간 전 (R06). */
    NOT_OPEN(HttpStatus.CONFLICT),
    /** ReserveAtomic(s): now >= ClosesAt. 발급 기간이 끝남 (R06). */
    CLOSED(HttpStatus.CONFLICT),
    /** ReserveAtomic(s): 캠페인이 일시 중지됨. 재개하면 받을 수 있다 (R07). */
    PAUSED(HttpStatus.CONFLICT),
    /** ReserveAtomic(s): 캠페인이 종료됨 (R07). */
    ENDED(HttpStatus.CONFLICT),
    /** ReserveAtomic(s): FreeSlots(u) = {}. 회원별 한도만큼 이미 받음(선점함). */
    MEMBER_LIMIT(HttpStatus.CONFLICT),
    /** ReserveAtomic(s): redisCount >= Limit. */
    SOLD_OUT(HttpStatus.CONFLICT),
    /** PublishFailCompensate(s): 확실한 발행 실패, 선점을 되돌림. 다시 요청할 수 있다. */
    FAILED(HttpStatus.SERVICE_UNAVAILABLE),
    /**
     * PublishGiveUp(s): 발행 결과를 알 수 없음. 선점은 유지되며 발급되었을 수도 있다.
     * 다시 요청하지 않아도 복구 작업이 이어서 발행한다 (R04.5). 같은 요청 ID 로 다시 요청해도 된다.
     */
    PUBLISH_PENDING(HttpStatus.ACCEPTED);

    private final HttpStatus status;

    IssueResult(HttpStatus status) {
        this.status = status;
    }

    public HttpStatus status() {
        return status;
    }
}
