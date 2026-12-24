package org.mifos.connector.channel.interceptor;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.Status;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.channel.recording.ChannelRecording;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.ContextConfiguration;

class GsmaRepeatsTest extends ChannelRecording {

    private static final String TRANSFER = "/channel/gsma/transfer";
    private static final String DEPOSIT = "/channel/gsma/deposit";
    private static final String BODY = """
            {"amount":"100.10","currency":"USD","debitParty":[{"key":"msisdn","value":"27710101999"}],
             "creditParty":[{"key":"accountid","value":"24450523"}]}""";

    private final String id = UUID.randomUUID().toString();

    @Autowired
    private IdInterceptor interceptor;

    @ParameterizedTest
    @CsvSource({ TRANSFER + ",", TRANSFER + ", ''", DEPOSIT + ",", DEPOSIT + ", ''" })
    void withoutTheHeaderItIsHandledAsToday(String path, String header) {
        assertThat(send(path, header, BODY).status()).isEqualTo(200);
        assertThat(send(path, header, BODY).status()).isEqualTo(200);

        assertThat(ZEEBE.started()).hasSize(2);
    }

    @ParameterizedTest
    @ValueSource(strings = { TRANSFER, DEPOSIT })
    void withTheHeaderTheSecondGetsTheFirstAnswer(String path) {
        Answer first = send(path, id, BODY);
        Answer second = send(path, id, BODY);

        assertReplay(second, first);
        assertThat(lastHeaders.firstValue(IdInterceptor.REPLAY_HEADER)).hasValue("true");
        assertThat(ZEEBE.started()).hasSize(1);
    }

    @Test
    void aValidationErrorReleasesTheId() {
        assertThat(send(TRANSFER, id, BODY.replace("100.10", "0")).status()).isEqualTo(400);

        assertThat(send(TRANSFER, id, BODY).status()).isEqualTo(200);
        assertThat(ZEEBE.started()).hasSize(1);
    }

    @ParameterizedTest
    @CsvSource({ TRANSFER + ", DEADLINE_EXCEEDED, 504", TRANSFER + ", UNAVAILABLE, 503", DEPOSIT + ", DEADLINE_EXCEEDED, 504",
            DEPOSIT + ", UNAVAILABLE, 503" })
    void aZeebeTimeoutKeepsTheId(String path, Status.Code code, int status) {
        ZEEBE.failStarts(code);

        assertThat(send(path, id, BODY).status()).isEqualTo(status);
        assertThat(send(path, id, BODY).status()).isEqualTo(409);
        assertThat(zeebeCalls()).containsExactly("newCreateInstanceCommand");
    }

    @ParameterizedTest
    @ValueSource(strings = { TRANSFER, DEPOSIT })
    void aMissingWorkflowReleasesTheId(String path) {
        ZEEBE.failStarts(Status.Code.NOT_FOUND);

        assertThat(send(path, id, BODY))
                .isEqualTo(json(412, "{\"responseCode\":\"01\",\"responseDescription\":\"Process definition not found\"}"));
        assertThat(send(path, id, BODY).status()).isEqualTo(200);
        assertThat(zeebeCalls()).containsExactly("newCreateInstanceCommand", "newCreateInstanceCommand");
    }

    @ParameterizedTest
    @ValueSource(strings = { TRANSFER, DEPOSIT })
    void aRefusedAnswerFormatKeepsTheId(String path) {
        String[] headers = { "Platform-TenantId", "greenbank", "X-CorrelationID", id, "Accept", "text/plain" };

        assertThat(post(path, BODY, headers).status()).isEqualTo(406);
        assertThat(post(path, BODY, headers).status()).isEqualTo(409);
        assertThat(ZEEBE.started()).hasSize(1);
    }

    @Test
    void aPathParameterDoesNotAvoidTheCheck() {
        Answer first = send(TRANSFER, id, BODY);

        assertReplay(send(TRANSFER + ";a=1", id, BODY), first);
        assertThat(ZEEBE.started()).hasSize(1);
    }

    @Test
    void aContextPathDoesNotAvoidTheCheck() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/ph" + TRANSFER);
        request.setContextPath("/ph");
        request.addHeader("X-CorrelationID", id);
        MockHttpServletResponse repeat = new MockHttpServletResponse();

        assertThat(interceptor.preHandle(request, new MockHttpServletResponse(), null)).isTrue();
        assertThat(interceptor.preHandle(request, repeat, null)).isFalse();
        assertThat(repeat.getStatus()).isEqualTo(409);
    }

    @Test
    void aDepositCanBeFoundByItsId() {
        send(DEPOSIT, id, BODY);
        send(DEPOSIT, null, BODY);

        assertThat(ZEEBE.started().get(0).variables()).containsEntry("clientCorrelationId", id);
        assertThat(ZEEBE.started().get(1).variables()).doesNotContainKey("clientCorrelationId");
    }

    /** Gazelle and the old chart set the list of checked paths this way. */
    @ContextConfiguration(initializers = WithAnApiListFromTheEnvironment.class)
    static class WithAnApiListFromTheEnvironment extends ChannelRecording
            implements ApplicationContextInitializer<ConfigurableApplicationContext> {

        @Override
        public void initialize(ConfigurableApplicationContext context) {
            context.getEnvironment().getPropertySources().addFirst(new SystemEnvironmentPropertySource("test-systemEnvironment",
                    Map.of("redis_idempotency_apiList", "/channel/transfer")));
        }

        @Test
        void anApiListFromTheEnvironmentDoesNotSwitchItOff() {
            String id = UUID.randomUUID().toString();

            Answer first = post(TRANSFER, BODY, "Platform-TenantId", "greenbank", "X-CorrelationID", id);
            Answer second = post(TRANSFER, BODY, "Platform-TenantId", "greenbank", "X-CorrelationID", id);

            assertReplay(second, first);
            assertThat(ZEEBE.started()).hasSize(1);
        }
    }

    private static void assertReplay(Answer second, Answer first) {
        assertThat(first.status()).isEqualTo(200);
        assertThat(second.status()).isEqualTo(200);
        assertThat(second.contentType()).isEqualTo("application/json;charset=ISO-8859-1");
        assertThat(second.body()).isEqualTo(first.body());
    }

    private Answer send(String path, String correlationId, String body) {
        return post(path, body, "Platform-TenantId", "greenbank", "X-CorrelationID", correlationId);
    }
}
