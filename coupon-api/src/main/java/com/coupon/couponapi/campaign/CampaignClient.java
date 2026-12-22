package com.coupon.couponapi.campaign;

import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.member.MemberGrade;
import com.coupon.couponapi.config.CouponProperties;
import java.net.http.HttpClient;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/**
 * 캠페인 한도, 대상 등급, 발급 기간을 원본(coupon-consumer 의 DB)에서 읽는다.
 * 시작한 캠페인만 캐시한다. 시작한 뒤에는 값이 바뀌지 않으므로 캐시가 낡을 수 없고,
 * 시작하기 전의 값은 바뀔 수 있으므로 캐시하지 않는다.
 */
@Component
public class CampaignClient {

    private final RestClient restClient;
    private final Map<Long, Campaign> started = new ConcurrentHashMap<>();

    public CampaignClient(CouponProperties properties) {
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
     * 진행 중인 캠페인을 돌려준다.
     *
     * @throws CampaignNotFoundException       없는 캠페인
     * @throws CampaignNotStartedException     아직 시작하지 않은 캠페인
     * @throws CampaignApiUnavailableException 캠페인 정보를 읽을 수 없음. 선점 전이므로 초과 발급과 무관하다
     */
    public Campaign getStarted(long couponId) {
        Campaign cached = started.get(couponId);
        if (cached != null) {
            return cached;
        }
        CampaignResponse response = fetch(couponId);
        if (!response.started()) {
            throw new CampaignNotStartedException(couponId);
        }
        Campaign campaign = new Campaign(couponId, response.totalLimit(), response.perMemberLimit(),
                response.eligibleGrades(), response.period());
        started.put(couponId, campaign);
        return campaign;
    }

    /**
     * 시작한 캠페인의 쿠폰 id 목록. 복구 작업이 확인할 대상이다. 새 캠페인이 생기므로 캐시하지 않는다.
     *
     * @throws CampaignApiUnavailableException 목록을 읽을 수 없음
     */
    public List<Long> startedCouponIds() {
        try {
            Long[] ids = restClient.get().uri("/api/campaigns/started").retrieve().body(Long[].class);
            return ids == null ? List.of() : List.of(ids);
        } catch (RestClientException e) {
            throw new CampaignApiUnavailableException(e);
        }
    }

    private CampaignResponse fetch(long couponId) {
        try {
            CampaignResponse response = restClient.get()
                    .uri("/api/campaigns/{couponId}", couponId)
                    .retrieve()
                    .body(CampaignResponse.class);
            // 대상 등급이나 기간이 없는 응답(옛 버전의 coupon-consumer)을 "제한 없음"으로 보면 받으면 안 되는 요청을 받을 수 있다.
            if (response == null || response.eligibleGrades() == null || response.eligibleGrades().isEmpty()
                    || response.period() == null) {
                throw new CampaignApiUnavailableException(null);
            }
            return response;
        } catch (HttpClientErrorException.NotFound e) {
            throw new CampaignNotFoundException(couponId);
        } catch (RestClientException e) {
            throw new CampaignApiUnavailableException(e);
        }
    }

    public record CampaignResponse(long couponId, long totalLimit, int perMemberLimit,
                                   Set<MemberGrade> eligibleGrades, IssuePeriod period, boolean started) {
    }

    public static class CampaignNotFoundException extends RuntimeException {
        public CampaignNotFoundException(long couponId) {
            super("없는 캠페인입니다: " + couponId);
        }
    }

    public static class CampaignNotStartedException extends RuntimeException {
        public CampaignNotStartedException(long couponId) {
            super("아직 시작하지 않은 캠페인입니다: " + couponId);
        }
    }

    public static class CampaignApiUnavailableException extends RuntimeException {
        public CampaignApiUnavailableException(Throwable cause) {
            super("캠페인 정보를 읽을 수 없습니다", cause);
        }
    }
}
