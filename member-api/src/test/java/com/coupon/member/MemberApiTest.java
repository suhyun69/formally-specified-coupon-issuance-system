package com.coupon.member;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.coupon.common.tla.TlaInvariant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest
@AutoConfigureMockMvc
class MemberApiTest {

    @Autowired
    MockMvc mvc;

    @Test
    @TlaInvariant("OnlyMembersIssued")
    void 가입한_회원만_Members_에_속한다() throws Exception {
        mvc.perform(post("/api/members").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"memberId\":\"alice\",\"name\":\"Alice\"}"))
                .andExpect(status().isCreated());

        mvc.perform(get("/api/members/alice/membership"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.member").value(true))
                .andExpect(jsonPath("$.grade").value("BASIC"));

        mvc.perform(get("/api/members/mallory/membership"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.member").value(false));
    }

    @Test
    @TlaInvariant("OnlyEligibleIssued")
    void 등급을_바꾸면_다음_확인부터_새_등급을_답한다() throws Exception {
        mvc.perform(post("/api/members").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"memberId\":\"carol\",\"name\":\"Carol\",\"grade\":\"VIP\"}"))
                .andExpect(status().isCreated());
        mvc.perform(get("/api/members/carol/membership")).andExpect(jsonPath("$.grade").value("VIP"));

        changeGrade("carol", "\"GOLD\"", 200);
        mvc.perform(get("/api/members/carol/membership")).andExpect(jsonPath("$.grade").value("GOLD"));

        changeGrade("carol", "\"PLATINUM\"", 400);
        changeGrade("carol", "null", 400);
        changeGrade("mallory", "\"VIP\"", 404);
    }

    private void changeGrade(String memberId, String grade, int expected) throws Exception {
        mvc.perform(put("/api/members/" + memberId + "/grade").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"grade\":" + grade + "}"))
                .andExpect(status().is(expected));
    }

    @Test
    void 같은_id_로_두_번_가입할_수_없다() throws Exception {
        String body = "{\"memberId\":\"bob\",\"name\":\"Bob\"}";
        mvc.perform(post("/api/members").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated());
        mvc.perform(post("/api/members").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isConflict());
    }
}
