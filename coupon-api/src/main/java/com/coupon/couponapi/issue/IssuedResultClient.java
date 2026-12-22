package com.coupon.couponapi.issue;

import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.couponapi.config.CouponProperties;
import java.net.http.HttpClient;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/** 발급의 원본(coupon-consumer 의 DB)에서 이 요청으로 이미 발급된 쿠폰을 찾는다 (R08). */
@Component
public class IssuedResultClient {

    private final RestClient restClient;

    public IssuedResultClient(CouponProperties properties) {
        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(properties.campaignApi().timeout())
                .build();
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(httpClient);
        requestFactory.setReadTimeout(properties.campaignApi().timeout());
        this.restClient = RestClient.builder()
                .baseUrl(properties.campaignApi().baseUrl())
                .requestFactory(requestFactory)
                .build();
    }

    /**
     * 명세 LookupResult(s). 반드시 요청 ID 로 찾는다. 회원으로 찾으면 다른 요청의 쿠폰을 이 요청의 결과로 답하게 된다.
     *
     * @throws ResultUnavailableException 확인할 수 없음. "발급되지 않음"으로 보면 안 된다
     */
    @TlaAction("LookupResult")
    @TlaConstant(value = "LookupBy", modelValue = "request")
    public boolean isIssued(long couponId, String userId, String requestId) {
        try {
            IssuedResponse response = restClient.get()
                    .uri("/api/issued-coupons/{couponId}/issued?memberId={userId}&requestId={requestId}",
                            couponId, userId, requestId)
                    .retrieve()
                    .body(IssuedResponse.class);
            if (response == null || response.issued() == null) {
                throw new ResultUnavailableException(null);
            }
            return response.issued();
        } catch (RestClientException e) {
            // 404 도 여기로 온다. 이 API 가 없는 옛 버전의 coupon-consumer 이므로 발급되지 않았다는 뜻이 아니다.
            throw new ResultUnavailableException(e);
        }
    }

    public record IssuedResponse(Boolean issued) {
    }

    public static class ResultUnavailableException extends RuntimeException {
        public ResultUnavailableException(Throwable cause) {
            super("발급 여부를 확인할 수 없습니다", cause);
        }
    }
}
