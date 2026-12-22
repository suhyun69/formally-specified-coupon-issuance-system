package com.coupon.couponapi.issue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.coupon.common.tla.TlaInvariant;
import com.coupon.couponapi.config.CouponProperties;
import com.coupon.couponapi.issue.IssuedResultClient.ResultUnavailableException;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** "발급되지 않음"과 "확인할 수 없음"을 구분하는지 실제 HTTP 응답으로 확인한다. */
class IssuedResultClientTest {

    private volatile int status = 200;
    private volatile String body = "";
    private volatile String uri;
    private HttpServer server;
    private IssuedResultClient client;

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            uri = exchange.getRequestURI().toASCIIString();
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        String url = "http://" + server.getAddress().getAddress().getHostAddress() + ":" + server.getAddress().getPort();
        client = new IssuedResultClient(new CouponProperties(
                new CouponProperties.CampaignApi(url, Duration.ofSeconds(2)),
                new CouponProperties.MemberApi(url, Duration.ofSeconds(2)),
                new CouponProperties.Publish(1, Duration.ofSeconds(1)),
                new CouponProperties.Topic(1, (short) 1),
                new CouponProperties.Recovery(Duration.ofSeconds(1), Duration.ofSeconds(1))));
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void 요청_ID_로_찾고_특수문자도_그대로_전달한다() {
        body = "{\"issued\":true}";
        assertThat(client.isIssued(1L, "u/1", "r&1+2")).isTrue();
        assertThat(uri).isEqualTo("/api/issued-coupons/1/issued?memberId=u%2F1&requestId=r%261%2B2");
        body = "{\"issued\":false}";
        assertThat(client.isIssued(1L, "u1", "r1")).isFalse();
    }

    @Test
    @TlaInvariant("IssuedNeverDenied")
    void 확인하지_못한_것을_발급되지_않음으로_보지_않는다() {
        for (int error : new int[] {404, 500, 503}) {
            status = error;
            assertThatThrownBy(() -> client.isIssued(1L, "u1", "r1")).isInstanceOf(ResultUnavailableException.class);
        }
        status = 200;
        body = "{}";
        assertThatThrownBy(() -> client.isIssued(1L, "u1", "r1")).isInstanceOf(ResultUnavailableException.class);
    }
}
