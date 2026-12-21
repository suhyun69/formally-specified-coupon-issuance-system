package com.coupon.couponapi.member;

import com.coupon.common.tla.TlaAction;
import com.coupon.couponapi.config.CouponProperties;
import java.net.http.HttpClient;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/** member-api 클라이언트. */
@Component
public class MemberClient {

    private final RestClient restClient;

    public MemberClient(CouponProperties properties) {
        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(properties.memberApi().timeout())
                .build();
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(httpClient);
        requestFactory.setReadTimeout(properties.memberApi().timeout());
        this.restClient = RestClient.builder()
                .baseUrl(properties.memberApi().baseUrl())
                .requestFactory(requestFactory)
                .build();
    }

    /**
     * 명세 CheckMember(s) 의 판정 "req[s] \in Members".
     * member-api 에 닿지 못하면 예외를 던진다. 이때 선점은 일어나지 않으므로 초과 발급과 무관하다.
     */
    @TlaAction("CheckMember")
    public boolean checkMember(String userId) {
        try {
            MembershipResponse response = restClient.get()
                    .uri("/api/members/{userId}/membership", userId)
                    .retrieve()
                    .body(MembershipResponse.class);
            return response != null && response.member();
        } catch (RestClientException e) {
            throw new MemberApiUnavailableException(e);
        }
    }

    public record MembershipResponse(String userId, boolean member) {
    }

    public static class MemberApiUnavailableException extends RuntimeException {
        public MemberApiUnavailableException(Throwable cause) {
            super("member-api 를 호출할 수 없습니다", cause);
        }
    }
}
