package com.coupon.couponapi.member;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.coupon.common.member.MemberGrade;
import com.coupon.couponapi.config.CouponProperties;
import com.coupon.couponapi.member.MemberClient.MemberApiUnavailableException;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** 등급을 확실히 알 때만 자격을 판정하는지 실제 HTTP 응답으로 확인한다. */
class MemberClientTest {

    private volatile String body = "";
    private HttpServer server;
    private MemberClient client;

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/api/members/u1/membership", exchange -> {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        String url = "http://" + server.getAddress().getAddress().getHostAddress() + ":" + server.getAddress().getPort();
        client = new MemberClient(new CouponProperties(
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
    void 회원의_지금_등급을_읽는다() {
        body = "{\"userId\":\"u1\",\"member\":true,\"grade\":\"GOLD\"}";
        assertThat(client.checkMember("u1")).contains(MemberGrade.GOLD);
        body = "{\"userId\":\"u1\",\"member\":true,\"grade\":\"VIP\"}"; // 캐시하지 않는다
        assertThat(client.checkMember("u1")).contains(MemberGrade.VIP);
        body = "{\"userId\":\"u1\",\"member\":false,\"grade\":null}";
        assertThat(client.checkMember("u1")).isEmpty();
    }

    @Test
    void 회원인데_등급을_알_수_없으면_판정하지_않고_실패한다() {
        body = "{\"userId\":\"u1\",\"member\":true}";
        assertThatThrownBy(() -> client.checkMember("u1")).isInstanceOf(MemberApiUnavailableException.class);
        body = "{\"userId\":\"u1\",\"member\":true,\"grade\":\"PLATINUM\"}";
        assertThatThrownBy(() -> client.checkMember("u1")).isInstanceOf(MemberApiUnavailableException.class);
    }
}
