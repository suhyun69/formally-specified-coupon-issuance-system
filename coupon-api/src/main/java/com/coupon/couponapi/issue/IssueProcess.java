package com.coupon.couponapi.issue;

import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaVariable;

/**
 * 요청 하나를 처리하는 coupon-api 워커(명세의 서버 s)의 지역 상태.
 * 명세의 pc[s], req[s], reqId[s], reqSlot[s], replaying[s], publishAttempts[s] 를 그대로 필드로 갖고, 허용된 전이만 메서드로 연다.
 * 허용되지 않은 전이를 시도하면 IllegalStateException 으로 즉시 드러난다.
 */
public final class IssueProcess {

    private final long couponId;

    @TlaVariable("pc")
    private Phase pc;

    /** 명세의 req[s]. 처리 중인 사용자. 끝나면 null (명세의 NoUser). */
    @TlaVariable("req")
    private String req;

    /** 명세의 reqId[s]. 처리 중인 요청 ID. 끝나면 null (명세의 NoRequest). */
    @TlaVariable("reqId")
    private String reqId;

    /** 명세의 reqSlot[s]. 선점했거나 재사용한 자리. 선점 전이거나 끝나면 0 (명세의 NoSlot). */
    @TlaVariable("reqSlot")
    private int reqSlot;

    /** 명세의 replaying[s]. 같은 요청 ID 로 앞서 선점한 자리를 재사용했는가. */
    @TlaVariable("replaying")
    private boolean replaying;

    /** 명세 R05 의 eligible[s]. 처리할 때의 등급이 캠페인의 대상 등급이었는가. */
    @TlaVariable("eligible")
    private boolean eligible;

    @TlaVariable("publishAttempts")
    private int publishAttempts;

    private IssueProcess(long couponId, String userId, String requestId) {
        this.couponId = couponId;
        this.req = userId;
        this.reqId = requestId;
        this.pc = Phase.CHECK_MEMBER;
        this.publishAttempts = 0;
    }

    /** 명세 Request(s, u, id): pc = "idle" -> "checkMember", req = u, reqId = id. */
    @TlaAction("Request")
    public static IssueProcess request(long couponId, String userId, String requestId) {
        return new IssueProcess(couponId, userId, requestId);
    }

    /** CheckMember(s) 통과, CheckEligibility(s): "checkMember" -> "reserve", eligible = 자격 판정 결과. */
    void toReserve(boolean eligible) {
        expect(Phase.CHECK_MEMBER);
        this.eligible = eligible;
        pc = Phase.RESERVE;
    }

    /** ReserveAtomic(s) 성공: "reserve" -> "publish", reqSlot = slot, replaying = 자리를 재사용했는지. */
    void toPublish(int slot, boolean replaying) {
        expect(Phase.RESERVE);
        pc = Phase.PUBLISH;
        reqSlot = slot;
        this.replaying = replaying;
    }

    /** Publish(s): "publish" -> "settle". */
    void toSettle() {
        expect(Phase.PUBLISH);
        pc = Phase.SETTLE;
    }

    /** PublishAmbiguousFailure(s): pc 는 "publish" 로 남고 publishAttempts[s] 가 1 증가. */
    void recordAmbiguousFailure() {
        expect(Phase.PUBLISH);
        publishAttempts++;
    }

    /** 명세 Finish(s): pc = "idle", req = NoUser, reqId = NoRequest, reqSlot = NoSlot, replaying = FALSE,
     * eligible = FALSE, publishAttempts = 0. */
    void finish() {
        pc = Phase.IDLE;
        req = null;
        reqId = null;
        reqSlot = 0;
        replaying = false;
        eligible = false;
        publishAttempts = 0;
    }

    public long couponId() {
        return couponId;
    }

    public Phase pc() {
        return pc;
    }

    public String req() {
        return req;
    }

    public String reqId() {
        return reqId;
    }

    /** 이 요청의 메시지가 이미 토픽에 있을 수 있는가. 그렇다면 선점을 되돌리면 안 된다. */
    public boolean mayBePublished() {
        return publishAttempts > 0 || replaying;
    }

    public boolean eligible() {
        return eligible;
    }

    public int reqSlot() {
        return reqSlot;
    }

    public int publishAttempts() {
        return publishAttempts;
    }

    private void expect(Phase expected) {
        if (pc != expected) {
            throw new IllegalStateException("pc = " + pc.tlaValue() + " 에서는 이 전이를 할 수 없습니다 (필요: "
                    + expected.tlaValue() + ")");
        }
    }
}
