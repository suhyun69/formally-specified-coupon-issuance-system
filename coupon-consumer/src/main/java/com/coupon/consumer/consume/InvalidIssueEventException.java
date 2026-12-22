package com.coupon.consumer.consume;

/**
 * 시작한 캠페인이 없거나 자리 번호가 회원별 한도를 벗어난 이벤트. coupon-api 는 이런 이벤트를 보내지 않는다.
 * 다시 받아도 결과가 같으므로 재시도하지 않고 DLT 로 보낸다.
 */
public class InvalidIssueEventException extends RuntimeException {

    public InvalidIssueEventException(String message) {
        super(message);
    }
}
