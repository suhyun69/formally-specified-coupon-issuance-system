package com.coupon.couponapi.campaign;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.coupon.common.campaign.CampaignState;
import com.coupon.common.campaign.IssuePeriod;
import com.coupon.common.member.MemberGrade;
import com.coupon.common.tla.TlaInvariant;
import com.coupon.couponapi.campaign.CampaignClient.CampaignApiUnavailableException;
import com.coupon.couponapi.campaign.CampaignClient.CampaignNotFoundException;
import com.coupon.couponapi.campaign.CampaignClient.CampaignNotStartedException;
import com.coupon.couponapi.config.CouponProperties;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** 시작한 캠페인만 캐시하는지 실제 HTTP 응답으로 확인한다. */
class CampaignClientTest {

    private final AtomicInteger calls = new AtomicInteger();
    private volatile Runnable onRequest = () -> { };
    private volatile int status = 200;
    private volatile String body = "";
    private HttpServer server;
    private final RedisClock clock = mock(RedisClock.class);
    private CampaignClient client;

    @BeforeEach
    void start() throws Exception {
        when(clock.nowMillis()).thenReturn(1_000L);
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/api/campaigns/", exchange -> {
            calls.incrementAndGet();
            onRequest.run();
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        String url = "http://" + server.getAddress().getAddress().getHostAddress() + ":" + server.getAddress().getPort();
        client = new CampaignClient(new CouponProperties(
                new CouponProperties.CampaignApi(url, Duration.ofSeconds(2)),
                new CouponProperties.MemberApi(url, Duration.ofSeconds(2)),
                new CouponProperties.Publish(1, Duration.ofSeconds(1)),
                new CouponProperties.Topic(1, (short) 1),
                new CouponProperties.Recovery(Duration.ofSeconds(1), Duration.ofSeconds(1))), clock);
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void 시작한_캠페인은_한_번만_조회한다() {
        body = campaign(100, 2, true);
        assertThat(client.getStarted(1L)).isEqualTo(new Campaign(1L, 100, 2, MemberGrade.ALL, IssuePeriod.ALWAYS, CampaignState.ACTIVE, 3_000L));
        assertThat(client.getStarted(1L)).isEqualTo(new Campaign(1L, 100, 2, MemberGrade.ALL, IssuePeriod.ALWAYS, CampaignState.ACTIVE, 3_000L));
        assertThat(calls).hasValue(1);
    }

    @Test
    void 시작_전_캠페인은_캐시하지_않아_바뀐_한도를_읽는다() {
        body = campaign(100, 1, false);
        assertThatThrownBy(() -> client.getStarted(1L)).isInstanceOf(CampaignNotStartedException.class);

        body = campaign(200, 3, true);
        assertThat(client.getStarted(1L)).isEqualTo(new Campaign(1L, 200, 3, MemberGrade.ALL, IssuePeriod.ALWAYS, CampaignState.ACTIVE, 3_000L));
    }

    @Test
    void 없는_캠페인과_조회_장애를_구분한다() {
        status = 404;
        assertThatThrownBy(() -> client.getStarted(1L)).isInstanceOf(CampaignNotFoundException.class);
        status = 500;
        assertThatThrownBy(() -> client.getStarted(1L)).isInstanceOf(CampaignApiUnavailableException.class);
    }

    @Test
    void 대상_등급을_읽고_없거나_모르는_등급이면_발급하지_않는다() {
        body = campaign(100, 1, true).replace("[\"BASIC\",\"SILVER\",\"GOLD\",\"VIP\"]", "[\"PLATINUM\"]");
        assertThatThrownBy(() -> client.getStarted(1L)).isInstanceOf(CampaignApiUnavailableException.class);
        body = "{\"couponId\":1,\"name\":\"c\",\"totalLimit\":100,\"perMemberLimit\":1,\"started\":true}";
        assertThatThrownBy(() -> client.getStarted(1L)).isInstanceOf(CampaignApiUnavailableException.class);

        body = campaign(100, 1, true).replace("[\"BASIC\",\"SILVER\",\"GOLD\",\"VIP\"]", "[\"VIP\"]");
        assertThat(client.getStarted(1L).eligibleGrades()).containsExactly(MemberGrade.VIP);
    }

    @Test
    void 발급_기간을_읽고_없으면_발급하지_않는다() {
        body = campaign(100, 1, true).replace("\"period\":{\"opensAt\":null,\"closesAt\":null},", "");
        assertThatThrownBy(() -> client.getStarted(1L)).isInstanceOf(CampaignApiUnavailableException.class);

        body = campaign(100, 1, true).replace("\"opensAt\":null,\"closesAt\":null",
                "\"opensAt\":\"2026-12-24T00:00:00Z\",\"closesAt\":\"2026-12-25T00:00:00+09:00\"");
        assertThat(client.getStarted(1L).period()).isEqualTo(new IssuePeriod(
                Instant.parse("2026-12-24T00:00:00Z"), Instant.parse("2026-12-24T15:00:00Z")));
    }

    @Test
    @TlaInvariant("NoReservationAfterStop")
    void 상태의_유효_시간은_읽기_전의_시각부터_센다() {
        body = campaign(100, 1, true);
        onRequest = () -> when(clock.nowMillis()).thenReturn(9_000L); // 응답이 오는 사이 시간이 흐름
        assertThat(client.getStarted(1L).validUntil()).isEqualTo(3_000L);
    }

    @Test
    void 만료되면_상태를_다시_읽고_같은_만료는_한_번만_읽는다() {
        body = campaign(100, 1, true);
        Campaign expired = client.getStarted(1L);
        body = body.replace("ACTIVE", "PAUSED");
        when(clock.nowMillis()).thenReturn(5_000L);

        Campaign renewed = client.renew(expired);
        assertThat(renewed.state()).isEqualTo(CampaignState.PAUSED);
        assertThat(renewed.validUntil()).isEqualTo(7_000L);
        assertThat(client.renew(expired)).isSameAs(renewed);
        assertThat(client.getStarted(1L)).isSameAs(renewed);
        assertThat(calls).hasValue(2);

        status = 500;
        assertThatThrownBy(() -> client.renew(renewed)).isInstanceOf(CampaignApiUnavailableException.class);
    }

    @Test
    void 상태나_유효_시간이_없거나_모르는_상태면_발급하지_않는다() {
        for (String bad : java.util.List.of(
                campaign(100, 1, true).replace("\"state\":\"ACTIVE\",", ""),
                campaign(100, 1, true).replace("ACTIVE", "ARCHIVED"),
                campaign(100, 1, true).replace(",\"stateLeaseMs\":2000", ""))) {
            body = bad;
            assertThatThrownBy(() -> client.getStarted(1L)).isInstanceOf(CampaignApiUnavailableException.class);
        }
    }

    @Test
    void 시작한_캠페인_목록을_읽는다() {
        body = "[1,7]";
        assertThat(client.startedCouponIds()).containsExactly(1L, 7L);
        status = 500;
        assertThatThrownBy(() -> client.startedCouponIds()).isInstanceOf(CampaignApiUnavailableException.class);
    }

    private static String campaign(long totalLimit, int perMemberLimit, boolean started) {
        return "{\"couponId\":1,\"name\":\"c\",\"totalLimit\":" + totalLimit + ",\"perMemberLimit\":" + perMemberLimit
                + ",\"eligibleGrades\":[\"BASIC\",\"SILVER\",\"GOLD\",\"VIP\"],\"period\":{\"opensAt\":null,\"closesAt\":null},\"started\":" + started
                + ",\"state\":" + (started ? "\"ACTIVE\"" : "null") + ",\"stateLeaseMs\":2000}";
    }
}
