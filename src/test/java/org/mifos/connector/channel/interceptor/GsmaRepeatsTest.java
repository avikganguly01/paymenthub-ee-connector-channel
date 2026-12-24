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
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.test.context.ContextConfiguration;

class GsmaRepeatsTest extends ChannelRecording {

    private static final String TRANSFER = "/channel/gsma/transfer";
    private static final String DEPOSIT = "/channel/gsma/deposit";
    private static final String BODY = """
            {"amount":"100.10","currency":"USD","debitParty":[{"key":"msisdn","value":"27710101999"}],
             "creditParty":[{"key":"accountid","value":"24450523"}]}""";

    private final String id = UUID.randomUUID().toString();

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

        assertSameAnswer(second, first);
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

            assertSameAnswer(second, first);
            assertThat(ZEEBE.started()).hasSize(1);
        }
    }

    /** A replay's Content-Type also names a charset, so only status and body are compared. */
    private static void assertSameAnswer(Answer second, Answer first) {
        assertThat(first.status()).isEqualTo(200);
        assertThat(second.status()).isEqualTo(200);
        assertThat(second.body()).isEqualTo(first.body());
    }

    private Answer send(String path, String correlationId, String body) {
        return post(path, body, "Platform-TenantId", "greenbank", "X-CorrelationID", correlationId);
    }
}
