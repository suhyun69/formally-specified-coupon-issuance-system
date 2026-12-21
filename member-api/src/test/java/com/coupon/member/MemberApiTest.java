package com.coupon.member;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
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
                .andExpect(jsonPath("$.member").value(true));

        mvc.perform(get("/api/members/mallory/membership"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.member").value(false));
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
