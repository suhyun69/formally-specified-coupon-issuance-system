package com.coupon.couponapi.campaign;

import com.coupon.common.campaign.CampaignState;
import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaVariable;
import com.coupon.couponapi.config.CouponProperties;
import java.net.http.HttpClient;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/**
 * 캠페인 한도, 대상 등급, 발급 기간, 상태를 원본(coupon-consumer 의 DB)에서 읽는다.
 * 시작한 캠페인만 캐시한다. 시작하기 전의 값은 바뀔 수 있으므로 캐시하지 않는다.
 *
 * <p>시작한 뒤에도 상태는 바뀔 수 있다(중지, 재개, 종료). 그래서 캐시한 상태에는 유효 시간이 있고,
 * 중지·종료는 그 시간이 지난 뒤에 성공으로 응답한다 (명세 R07 의 임대).
 */
@Component
public class CampaignClient {

    private final RestClient restClient;
    private final RedisClock clock;
    /** 명세의 lease[s]. 시작한 캠페인만 넣는다. */
    @TlaVariable("lease")
    @TlaConstant(value = "StateCheck", modelValue = "lease")
    private final Map<Long, Campaign> leases = new ConcurrentHashMap<>();
    /** 진행 중인 다시 읽기. 끝나면 성공이든 실패든 지운다. */
    private final Map<Long, CompletableFuture<Campaign>> renewals = new ConcurrentHashMap<>();

    public CampaignClient(CouponProperties properties, RedisClock clock) {
        this.clock = clock;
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
     * 시작한 캠페인을 돌려준다. 중지됐거나 종료한 캠페인도 돌려준다. 앞서 선점한 요청의 재시도는 받아야 하기 때문이다.
     * 상태의 유효 시간이 지났을 수 있다. 그때는 reserveAtomic 이 LEASE_EXPIRED 로 알려 주므로 {@link #renew} 를 부른다.
     *
     * @throws CampaignNotFoundException       없는 캠페인
     * @throws CampaignNotStartedException     아직 시작하지 않은 캠페인
     * @throws CampaignApiUnavailableException 캠페인 정보를 읽을 수 없음. 선점 전이므로 초과 발급과 무관하다
     */
    public Campaign getStarted(long couponId) {
        Campaign cached = leases.get(couponId);
        return cached != null ? cached : read(couponId);
    }

    /**
     * 유효 시간이 지난 캠페인을 다시 읽는다. 동시에 만료를 만난 요청들은 한 번만 읽고 결과를 나눠 쓴다.
     * 실패도 나눠 쓴다. 나누지 않으면 캠페인 API 가 멈췄을 때 기다리던 요청이 차례로 타임아웃을 겪는다.
     * 실패는 저장하지 않으므로 그 뒤에 온 요청은 다시 읽는다.
     *
     * @throws CampaignApiUnavailableException 다시 읽을 수 없음. 중지됐는지 알 수 없으므로 새로 발급하지 않는다
     */
    public Campaign renew(Campaign expired) {
        long couponId = expired.couponId();
        CompletableFuture<Campaign> mine = new CompletableFuture<>();
        CompletableFuture<Campaign> running = renewals.putIfAbsent(couponId, mine);
        if (running != null) {
            return await(running);
        }
        try {
            // 자리를 잡은 뒤에 확인한다. 먼저 확인하면 그 사이에 끝난 다시 읽기를 놓치고 또 읽을 수 있다.
            Campaign current = leases.get(couponId);
            Campaign renewed = current != null && current != expired ? current : read(couponId);
            mine.complete(renewed);
            return renewed;
        } catch (Throwable e) {
            mine.completeExceptionally(e);
            throw e;
        } finally {
            renewals.remove(couponId, mine);
        }
    }

    private static Campaign await(CompletableFuture<Campaign> running) {
        try {
            return running.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException cause) {
                throw cause;
            }
            throw e;
        }
    }

    /** 명세 ReceiveState(s). 유효 시간은 반드시 읽기 전의 시각부터 센다. 응답이 늦어도 그만큼 늘어나지 않는다. */
    @TlaAction("ReceiveState")
    @TlaConstant(value = "LeaseFromReadStart", modelValue = "TRUE")
    private Campaign read(long couponId) {
        long readFrom = clock.nowMillis();
        CampaignResponse response = fetch(couponId);
        if (!response.started()) {
            throw new CampaignNotStartedException(couponId);
        }
        Campaign campaign = new Campaign(couponId, response.totalLimit(), response.perMemberLimit(),
                response.eligibleGrades(), response.period(), response.state(), readFrom + response.stateLeaseMs());
        leases.put(couponId, campaign);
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
            // 대상 등급, 기간, 상태가 없는 응답(옛 버전의 coupon-consumer)을 "제한 없음"으로 보면 받으면 안 되는 요청을 받을 수 있다.
            if (response == null || response.eligibleGrades() == null || response.eligibleGrades().isEmpty()
                    || response.period() == null || response.stateLeaseMs() <= 0
                    || (response.started() && response.state() == null)) {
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
                                   Set<MemberGrade> eligibleGrades, IssuePeriod period, boolean started,
                                   CampaignState state, @TlaConstant("Lease") long stateLeaseMs) {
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
