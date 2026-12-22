package com.coupon.couponapi.issue;

import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaVariable;

/**
 * 요청 하나를 처리하는 coupon-api 워커(명세의 서버 s)의 지역 상태.
 * 명세의 pc[s], req[s], reqSlot[s], publishAttempts[s] 를 그대로 필드로 갖고, 허용된 전이만 메서드로 연다.
 * 허용되지 않은 전이를 시도하면 IllegalStateException 으로 즉시 드러난다.
 */
public final class IssueProcess {

    private final long couponId;

    @TlaVariable("pc")
    private Phase pc;

    /** 명세의 req[s]. 처리 중인 사용자. 끝나면 null (명세의 NoUser). */
    @TlaVariable("req")
    private String req;

    /** 명세의 reqSlot[s]. 선점한 자리. 선점 전이거나 끝나면 0 (명세의 NoSlot). */
    @TlaVariable("reqSlot")
    private int reqSlot;

    @TlaVariable("publishAttempts")
    private int publishAttempts;

    private IssueProcess(long couponId, String userId) {
        this.couponId = couponId;
        this.req = userId;
        this.pc = Phase.CHECK_MEMBER;
        this.publishAttempts = 0;
    }

    /** 명세 Request(s, u): pc = "idle" -> "checkMember", req = u. */
    @TlaAction("Request")
    public static IssueProcess request(long couponId, String userId) {
        return new IssueProcess(couponId, userId);
    }

    /** CheckMember(s) 통과: "checkMember" -> "reserve". */
    void toReserve() {
        expect(Phase.CHECK_MEMBER);
        pc = Phase.RESERVE;
    }

    /** ReserveAtomic(s) 성공: "reserve" -> "publish", reqSlot = slot. */
    void toPublish(int slot) {
        expect(Phase.RESERVE);
        pc = Phase.PUBLISH;
        reqSlot = slot;
    }

    /** PublishAmbiguousFailure(s): pc 는 "publish" 로 남고 publishAttempts[s] 가 1 증가. */
    void recordAmbiguousFailure() {
        expect(Phase.PUBLISH);
        publishAttempts++;
    }

    /** 명세 Finish(s): pc = "idle", req = NoUser, reqSlot = NoSlot, publishAttempts = 0. */
    void finish() {
        pc = Phase.IDLE;
        req = null;
        reqSlot = 0;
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
