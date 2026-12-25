package org.mifos.connector.channel.api;

import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mifos.connector.channel.recording.ChannelRecording;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

@ExtendWith(OutputCaptureExtension.class)
class RefusedRequestTest extends ChannelRecording {

    @Test
    void anUnreadableBodyIsNotLogged(CapturedOutput log) {
        Answer answer = post("/channel/transfer", "{\"payer\":{\"name\":Zanzibar", "Platform-TenantId", "greenbank");

        assertThat(answer.status()).isEqualTo(400);
        assertThat(log).doesNotContain("Zanzibar");
    }

    @Test
    void aBillersUnreadableAnswerIsNotLogged(CapturedOutput log) {
        OTHERS.stubFor(any(anyUrl()).willReturn(okJson("Zanzibar")));

        Answer answer = post("/accounts/validate/a/1", "{}", "amsUrl", others(), "amsName", "paygops", "accountHoldingInstitutionId",
                "gorilla");

        assertThat(answer).isEqualTo(json(200, "{\"reconciled\":false}"));
        assertThat(log).doesNotContain("Zanzibar");
    }

    @Test
    void aGsmaCustomDataEntryWithoutAKeyIsRefusedAgainOnARepeatAndNotLogged(CapturedOutput log) {
        String body = """
                {"customData":[{"value":"v"}],"payer":[{"partyIdType":"MSISDN","partyIdIdentifier":"27710101999"}]}""";

        for (int attempt = 0; attempt < 2; attempt++) {
            Answer answer = post("/channel/gsma/transaction", body, "X-CorrelationID", "c-no-key", "Platform-TenantId", "greenbank",
                    "amsName", "paygops", "accountHoldingInstitutionId", "gorilla", "X-CallbackURL", "http://caller/done");

            assertThat(answer).isEqualTo(json(400, "{\"violations\":[\"invalid request: InternalClientException\"]}"));
        }
        assertThat(ZEEBE.started()).isEmpty();
        assertThat(log).doesNotContain("27710101999");
    }

    @Test
    void aBrokenJobRequestIsNotLogged(CapturedOutput log) {
        Answer answer = post("/channel/job/resolve", "{\"27710101999\":1,\"27710101999\":2}");

        assertThat(answer.status()).isEqualTo(500);
        assertThat(log).doesNotContain("27710101999");
    }

    @Test
    void aTransferCodeWithoutAValueFailsTheStateLookup() {
        OTHERS.stubFor(any(urlPathEqualTo("/api/v1/transfers"))
                .willReturn(okJson("{\"content\":[{\"workflowInstanceKey\":1,\"transactionId\":\"t-1\"}]}")));
        OTHERS.stubFor(any(urlPathEqualTo("/api/v1/transfer/1")).willReturn(okJson("{\"variables\":[{\"name\":\"transferCode\"}]}")));

        Answer answer = get("/channel/txnState/c-1", "Platform-TenantId", "greenbank", "requestType", "transfers");

        assertThat(answer.status()).isEqualTo(500);
    }

    @Test
    void aViolationIsWordedInTheCallersLanguage() {
        Answer answer = post("/channel/transfer", "{\"payer\":{}}", "Platform-TenantId", "greenbank", "Accept-Language", "de");

        assertThat(answer).isEqualTo(json(400, "{\"violations\":[\"amount --- darf nicht null sein\"]}"));
    }

    @Test
    void aWrongMethodIs405AndSaysWhichOnesThePathTakes() {
        Answer answer = get("/channel/transfer", "Platform-TenantId", "greenbank");

        assertThat(answer)
                .isEqualTo(json(405, "{\"responseCode\":\"01\",\"responseDescription\":\"This endpoint doesn't take that method\"}"));
        assertThat(lastHeaders.firstValue("Allow")).hasValueSatisfying(allow -> assertThat(allow).contains("POST"));
    }

    @Test
    void aWrongContentTypeIsAClientError() {
        Answer answer = post("/channel/transfer", "x", "Content-Type", "text/plain", "Platform-TenantId", "greenbank");

        assertThat(answer)
                .isEqualTo(json(415, "{\"responseCode\":\"01\",\"responseDescription\":\"The request isn't valid for this API\"}"));
    }
}
