package org.mifos.connector.channel.recording;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.serverError;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.withSettings;

import com.github.tomakehurst.wiremock.WireMockServer;
import io.camunda.zeebe.client.api.ZeebeFuture;
import io.camunda.zeebe.client.api.command.FinalCommandStep;
import io.camunda.zeebe.client.api.command.ResolveIncidentCommandStep1;
import io.camunda.zeebe.client.api.command.SetVariablesCommandStep1;
import io.camunda.zeebe.client.api.command.UpdateRetriesJobCommandStep1;
import io.camunda.zeebe.client.impl.ZeebeObjectMapper;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.invocation.InvocationOnMock;
import org.springframework.test.context.TestPropertySource;

class LookupsAndOperatorCallsTest extends ChannelRecording {

    private static final String COMPLETED = """
            {"workflowInstanceKey":2251799813685249,"transactionId":"t-1","startedAt":1798106400000,"completedAt":1798106401000,
             "status":"COMPLETED","amount":100.10,"currency":"USD","clientCorrelationId":"c-1"}""";
    private static final String RUNNING = """
            {"workflowInstanceKey":2251799813685249,"transactionId":"t-1","startedAt":1798106400000,"completedAt":null,
             "status":"IN_PROGRESS"}""";
    // as ops-app stores them: the value of a text variable is JSON itself
    private static final String VARIABLES = """
            {"name":"amount","value":"1"},{"name":"transferCode","value":"\\"tc-1\\""},
            {"name":"channelRequest","value":"\\"{\\\\\\"clientRefId\\\\\\":\\\\\\"r-1\\\\\\"}\\""}""";

    // channel-greenbank:secret, channel-redbank:p%ss w+rd and client:
    private static final String GREENBANKS_CLIENT = "Basic Y2hhbm5lbC1ncmVlbmJhbms6c2VjcmV0";
    private static final String REDBANKS_CLIENT = "Basic Y2hhbm5lbC1yZWRiYW5rOnAlc3MgdytyZA==";
    private static final String FIXED = "Basic Y2xpZW50Og==";

    private static final String BY_CORRELATION_ID = "GET /api/v1/transfers?page=0&size=1&clientCorrelationId=";
    private static final String DETAILS = "GET /api/v1/transfer/2251799813685249";

    // GET /channel/transfer/{id}

    @Test
    void aCompletedTransferIsCommitted() {
        assertCommittedAfterThreeCalls(this);
    }

    @ParameterizedTest
    @MethodSource("notOneCompletedTransfer")
    void anythingButOneCompletedTransferIsReceived(String found, int calls) {
        opsAppHas(found, "");

        assertThat(transfer("t-1", "greenbank"))
                .isEqualTo(json(200, "{\"clientRefId\":\"000000\",\"transactionId\":\"t-1\",\"transferState\":\"RECEIVED\"}"));
        assertThat(sent()).hasSize(calls);
    }

    private static Stream<Arguments> notOneCompletedTransfer() {
        return Stream.of(arguments(RUNNING, 3), arguments("", 2), arguments(COMPLETED + "," + COMPLETED, 2));
    }

    @ParameterizedTest
    @CsvSource({ "a+b, a+b, a+b", "a%20b%25%26c, a%20b%25&c, a b%&c" })
    void today_aPlusOrAnAmpersandInATransactionIdIsNotEncodedForOpsApp(String id, String asSent, String answered) {
        opsAppHas("", "");

        assertThat(transfer(id, "redbank").body()).extracting("transactionId").isEqualTo(answered);
        assertThat(sent()).containsExactly(call("POST /oauth/token?grant_type=client_credentials", REDBANKS_CLIENT, "redbank"),
                call("GET /api/v1/transfers?page=0&size=20&transactionId=" + asSent, "Bearer token-1", "redbank"));
    }

    @ParameterizedTest
    @CsvSource({ "/oauth/token, 1", "/api/v1/transfers, 2", "/api/v1/transfer/.*, 3" })
    void anErrorOfTheTokenServiceOrOpsAppEndsTheLookupByTransactionId(String failing, int calls) {
        opsAppHas(COMPLETED, VARIABLES);
        OTHERS.stubFor(any(urlPathMatching(failing)).willReturn(serverError()));

        assertThat(transfer("t-1", "greenbank")).isEqualTo(json(500, "{\"error\":\"The request failed; its outcome is unknown\"}"));
        assertThat(sent()).hasSize(calls);
    }

    @ParameterizedTest
    @ValueSource(strings = { "/oauth/token", "/api/v1/transfers", "/api/v1/transfer/.*" })
    void today_anAnswerWithoutTheExpectedFieldIsBlamedOnTheCaller(String incomplete) {
        opsAppHas(COMPLETED, VARIABLES);
        OTHERS.stubFor(any(urlPathMatching(incomplete)).willReturn(okJson("{}")));

        assertThat(transfer("t-1", "greenbank")).isEqualTo(json(400, "{\"violations\":[\"invalid request: JSONException\"]}"));
    }

    // GET /channel/txnState/{id}

    @ParameterizedTest
    @ValueSource(strings = { "transfers", "" })
    void aCompletedTransferIsFoundByItsCorrelationId(String requestType) {
        opsAppHas(COMPLETED, VARIABLES);

        assertThat(state("c-1", "greenbank", requestType))
                .isEqualTo(json(200, "{\"transactionId\":\"t-1\",\"transferState\":\"COMMITTED\"}"));
        assertThat(sent()).containsExactly(call(BY_CORRELATION_ID + "c-1", FIXED, "greenbank"), call(DETAILS, FIXED, "greenbank"));
    }

    @Test
    void today_aTransactionRequestThatOpsAppFindsIsAnsweredAsUnclear() {
        // ops-app gives a transaction request a state and an authType, and no status
        opsAppHas("{\"workflowInstanceKey\":\"2251799813685249\",\"transactionId\":\"t-1\",\"state\":\"ACCEPTED\",\"authType\":\"NONE\"}",
                "");

        assertUnclear(state("c-1", "greenbank", "transactionRequests"));
        assertThat(sent()).containsExactly(call("GET /api/v1/transactionRequests/?clientCorrelationId=c-1", FIXED, "greenbank"));
    }

    @ParameterizedTest
    @MethodSource("noCompletedTransfer")
    void theStateOfAnUnfinishedOrUnknownTransferIsReceived(String found, String answer, int calls) {
        opsAppHas(found, "");

        assertThat(state("c-1", "greenbank", "transfers")).isEqualTo(json(200, answer));
        assertThat(sent()).hasSize(calls);
    }

    private static Stream<Arguments> noCompletedTransfer() {
        return Stream.of(arguments(RUNNING, "{\"transactionId\":\"t-1\",\"transferState\":\"RECEIVED\"}", 2),
                arguments("", "{\"transferState\":\"RECEIVED\"}", 1));
    }

    @ParameterizedTest
    @CsvSource({ "a+b, a+b", "a%20b%25%26c, a%20b%25&c" })
    void today_aPlusOrAnAmpersandInACorrelationIdIsNotEncodedForOpsApp(String id, String asSent) {
        opsAppHas("", "");
        state(id, "redbank", "transfers");

        assertThat(sent()).containsExactly(call(BY_CORRELATION_ID + asSent, FIXED, "redbank"));
    }

    @Test
    void today_aFieldThatOpsAppAddsBreaksTheLookupByCorrelationId() {
        opsAppHas(COMPLETED.replaceFirst("\\{", "{\"added\":1,"), VARIABLES);

        assertStateUnclear(state("c-1", "greenbank", "transfers"), 1);
    }

    @ParameterizedTest
    @CsvSource({ "/api/v1/transfers, 1", "/api/v1/transfer/.*, 2" })
    void anErrorOfOpsAppEndsTheLookupByCorrelationId(String failing, int calls) {
        opsAppHas(COMPLETED, VARIABLES);
        OTHERS.stubFor(any(urlPathMatching(failing)).willReturn(serverError()));

        assertStateUnclear(state("c-1", "greenbank", "transfers"), calls);
    }

    // Tenants, for both

    @Test
    void anUnknownTenantIsRefusedAndNobodyAsked() {
        Answer refused = json(400, "{\"error\":\"Missing or unknown Platform-TenantId\"}");

        assertThat(transfer("t-1", "nobank")).isEqualTo(refused);
        assertThat(state("c-1", "nobank", "transfers")).isEqualTo(refused);
        assertThat(sent()).isEmpty();
    }

    @Test
    void aTenantWithoutAClientFailsAndNobodyIsAsked() {
        assertThat(transfer("t-1", "purplebank")).isEqualTo(json(500, "{\"error\":\"The request failed; its outcome is unknown\"}"));
        assertStateUnclear(state("c-1", "purplebank", "transfers"), 0);
    }

    @OtherSettings
    static class WithAuthenticationForOpsApp extends ChannelRecording {

        @Test
        void aLookupByTransactionIdIsTheSame() {
            assertCommittedAfterThreeCalls(this);
        }

        @Test
        void today_aLookupByCorrelationIdFetchesATokenAndDoesNotUseIt() {
            opsAppHas(COMPLETED, VARIABLES);

            assertThat(state(this, "c-1", "greenbank", "transfers"))
                    .isEqualTo(json(200, "{\"transactionId\":\"t-1\",\"transferState\":\"COMMITTED\"}"));
            assertThat(sent()).containsExactly(
                    call("POST /oauth/token?username=channel-greenbank&password=secret&grant_type=password", FIXED, "greenbank"),
                    call(BY_CORRELATION_ID + "c-1", FIXED, "greenbank"), call(DETAILS, FIXED, "greenbank"));
        }

        @Test
        void today_aSecretWithSpecialCharactersIsEncodedTwice() {
            opsAppHas("", "");
            state(this, "c-1", "redbank", "transfers");

            assertThat(sent().getFirst()).isEqualTo(
                    call("POST /oauth/token?username=channel-redbank&password=p%2525ss%2520w+rd&grant_type=password", FIXED, "redbank"));
        }

        @Test
        void aTokenCallLeavesTheProcessWideHostNameCheckAlone() {
            HostnameVerifier before = HttpsURLConnection.getDefaultHostnameVerifier();
            HostnameVerifier own = (host, session) -> false;
            HttpsURLConnection.setDefaultHostnameVerifier(own);
            try {
                opsAppHas("", "");
                state(this, "c-1", "greenbank", "transfers");
                assertThat(sent()).hasSize(2);
                assertThat(HttpsURLConnection.getDefaultHostnameVerifier()).isSameAs(own);
            } finally {
                HttpsURLConnection.setDefaultHostnameVerifier(before);
            }
        }

        @Test
        void anErrorOfTheTokenServiceEndsTheLookupByCorrelationId() {
            opsAppHas(COMPLETED, VARIABLES);
            OTHERS.stubFor(any(urlPathMatching("/oauth/token")).willReturn(serverError()));

            assertStateUnclear(state(this, "c-1", "greenbank", "transfers"), 1);
        }
    }

    @TestPropertySource(properties = { "rest.authorization.host=https://localhost:${others.https-port}", "operations.auth-enabled=true" })
    static class WithATokenServiceThatHasAnotherHostsCertificate extends ChannelRecording {

        @BeforeAll
        static void trustWireMocksCertificate(@TempDir Path folder) throws Exception {
            try (InputStream keystore = WireMockServer.class.getResourceAsStream("/keystore")) {
                Files.copy(keystore, folder.resolve("trusted"));
            }
            System.setProperty("javax.net.ssl.trustStore", folder.resolve("trusted").toString());
            System.setProperty("javax.net.ssl.trustStorePassword", "password");
            readTrustStoreAgain();
        }

        @AfterAll
        static void trustAsBefore() throws Exception {
            System.clearProperty("javax.net.ssl.trustStore");
            System.clearProperty("javax.net.ssl.trustStorePassword");
            readTrustStoreAgain();
        }

        private static void readTrustStoreAgain() throws Exception {
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, null, null);
            SSLContext.setDefault(context);
        }

        @Test
        void neitherLookupAsksIt() throws Exception {
            opsAppHas(COMPLETED, VARIABLES);
            // a plain socket checks who signed the certificate and not whose it is
            try (SSLSocket socket = (SSLSocket) SSLContext.getDefault().getSocketFactory().createSocket("localhost", OTHERS.httpsPort())) {
                socket.startHandshake();
            }

            assertStateUnclear(state(this, "c-1", "greenbank", "transfers"), 0);
            assertThat(get("/channel/transfer/t-1", "Platform-TenantId", "greenbank").status()).isEqualTo(500);
            assertThat(sent()).isEmpty();
        }
    }

    // POST /accounts/validate/{name}/{value}

    private static final String ACCOUNT = """
            {"primaryIdentifier":{"key":"MSISDN","value":"27710101999"},"secondaryIdentifier":{"key":"ACCOUNTID","value":"24450523"},
             "customData":[{"key":"a","value":1.5}]}""";

    @Test
    void anAccountIsValidatedByTheBillerInTheHeaders() {
        String account = """
                {"transactionId":"t-1","accountHoldingInstitutionId":"gorilla","amount":"100.10","currency":"USD",
                 "msisdn":"27710101999","reconciled":true,"amsName":"paygops"}""";
        OTHERS.stubFor(any(urlPathMatching("/.*")).willReturn(okJson(account)));

        assertThat(validate(others())).isEqualTo(json(200, account));
        assertThat(sent()).containsExactly("""
                POST /api/v1/paybill/validate/paygops
                accountholdinginstitutionid: gorilla
                {"customData":[{"key":"a","value":1.5}],"primaryIdentifier":{"key":"MSISDN","value":"27710101999"},\
                "secondaryIdentifier":{"key":"ACCOUNTID","value":"24450523"}}""");
    }

    @Test
    void today_aBillerThatFailsOrCannotBeReachedIsAnsweredAsNotReconciled() {
        OTHERS.stubFor(any(urlPathMatching("/.*")).willReturn(aResponse().withStatus(500).withBody("{\"reconciled\":true}")));

        assertThat(validate(others())).isEqualTo(json(200, "{\"reconciled\":false}"));
        assertThat(sent()).hasSize(1);
        assertThat(validate("http://localhost:1")).isEqualTo(json(200, "{\"reconciled\":false}"));
    }

    private Answer validate(String biller) {
        // the biller is asked about the account in the body, not about the one in the path
        return post("/accounts/validate/OTHER/1", ACCOUNT, "amsUrl", biller, "amsName", "paygops", "accountHoldingInstitutionId",
                "gorilla");
    }

    // What operators call

    private static final String FAILED_JOB = """
            {"incident":{"key":13,"jobKey":12,"elementInstanceKey":11,"newRetries":3},"variables":%s}""";

    @Test
    void today_aJobIsResolvedInThreeCommandsAndAnsweredAsUnclear() {
        List<Object> steps = stepsOfCommands();

        assertUnclear(post("/channel/job/resolve", FAILED_JOB.formatted("{\"a\":1,\"b\":\"text\",\"c\":true}")));
        assertThat(steps).containsExactly("newSetVariablesCommand", 11L, "variables", Map.of("a", 1, "b", "text", "c", true), "send",
                "newUpdateRetriesCommand", 12L, "retries", 3, "send", "newResolveIncidentCommand", 13L, "send");
        assertThat(zeebeCalls()).hasSize(3);
    }

    @Test
    void aJobThatIsNotNamedIsNotResolved() {
        assertUnclear(post("/channel/job/resolve", "{}"));
        assertThat(zeebeCalls()).isEmpty();
    }

    @Test
    void today_theOtherThreeOperatorCallsDoNotReachZeebe() {
        String body = FAILED_JOB.formatted("{\"a\":1}");

        assertThat(post("/channel/workflow/resolve", body)).isEqualTo(new Answer(200, null, ""));
        assertThat(post("/channel/workflow/2251799813685249/cancel", ""))
                .isEqualTo(new Answer(200, "text/plain;charset=UTF-8", "{\"violations\":[\"invalid request: NumberFormatException\"]}"));
        assertUnclear(post("/channel/transaction/2251799813685249/resolve", body));
        assertThat(zeebeCalls()).isEmpty();
    }

    @Test
    void theIndexIsEmpty() {
        assertThat(get("/")).isEqualTo(new Answer(200, "text/plain;charset=UTF-8", ""));
    }

    @Test
    void today_theGsmaIndexDoesNotExist() {
        assertThat(get("/channel/gsma")).isEqualTo(json(404, "{\"responseCode\":\"01\",\"responseDescription\":\"No such endpoint\"}"));
    }

    private Answer transfer(String id, String tenant) {
        return get("/channel/transfer/" + id, "Platform-TenantId", tenant);
    }

    private Answer state(String id, String tenant, String requestType) {
        return state(this, id, tenant, requestType);
    }

    private static Answer state(ChannelRecording service, String id, String tenant, String requestType) {
        return service.get("/channel/txnState/" + id, "Platform-TenantId", tenant, "requestType", requestType);
    }

    private static void opsAppHas(String transfers, String variables) {
        OTHERS.stubFor(any(urlPathMatching("/oauth/token")).willReturn(okJson("{\"access_token\":\"token-1\"}")));
        OTHERS.stubFor(
                any(urlPathMatching("/api/v1/(transfers|transactionRequests/)")).willReturn(okJson("{\"content\":[" + transfers + "]}")));
        OTHERS.stubFor(any(urlPathMatching("/api/v1/transfer/.*")).willReturn(okJson("{\"variables\":[" + variables + "]}")));
    }

    private static String call(String request, String authorization, String tenant) {
        return request + "\nauthorization: " + authorization + "\nplatform-tenantid: " + tenant;
    }

    private static void assertCommittedAfterThreeCalls(ChannelRecording service) {
        opsAppHas(COMPLETED, VARIABLES);

        assertThat(service.get("/channel/transfer/t-1", "Platform-TenantId", "greenbank")).isEqualTo(
                json(200, "{\"clientRefId\":\"r-1\",\"transactionId\":\"t-1\",\"transferId\":\"tc-1\",\"transferState\":\"COMMITTED\"}"));
        assertThat(sent()).containsExactly(call("POST /oauth/token?grant_type=client_credentials", GREENBANKS_CLIENT, "greenbank"),
                call("GET /api/v1/transfers?page=0&size=20&transactionId=t-1", "Bearer token-1", "greenbank"),
                call(DETAILS, "Bearer token-1", "greenbank"));
    }

    private static void assertStateUnclear(Answer answer, int calls) {
        assertUnclear(answer);
        assertThat(sent()).hasSize(calls);
    }

    private static void assertUnclear(Answer answer) {
        assertThat(answer)
                .isEqualTo(json(500, "{\"responseCode\":\"01\",\"responseDescription\":\"The request failed; its outcome is unknown\"}"));
    }

    /** Every step of the three commands and what it was given, in the order the service took them. */
    private static List<Object> stepsOfCommands() {
        List<Object> steps = new ArrayList<>();
        doAnswer(call -> command(steps, call, SetVariablesCommandStep1.class, SetVariablesCommandStep1.SetVariablesCommandStep2.class))
                .when(ZEEBE.client()).newSetVariablesCommand(anyLong());
        doAnswer(call -> command(steps, call, UpdateRetriesJobCommandStep1.class,
                UpdateRetriesJobCommandStep1.UpdateRetriesJobCommandStep2.class)).when(ZEEBE.client()).newUpdateRetriesCommand(anyLong());
        doAnswer(call -> command(steps, call, ResolveIncidentCommandStep1.class, FinalCommandStep.class)).when(ZEEBE.client())
                .newResolveIncidentCommand(anyLong());
        return steps;
    }

    private static Object command(List<Object> steps, InvocationOnMock first, Class<?> type, Class<?> next) {
        note(steps, first);
        return mock(type, withSettings().extraInterfaces(next).defaultAnswer(step -> {
            note(steps, step);
            return step.getMethod().getName().equals("send") ? mock(ZeebeFuture.class) : step.getMock();
        }));
    }

    private static void note(List<Object> steps, InvocationOnMock step) {
        steps.add(step.getMethod().getName());
        for (Object given : step.getArguments()) {
            // variables may be given as a map or as JSON
            boolean variables = step.getMethod().getName().equals("variables");
            steps.add(variables ? parse(given instanceof String json ? json : new ZeebeObjectMapper().toJson(given)) : given);
        }
    }
}
