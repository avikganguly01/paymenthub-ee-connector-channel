package org.mifos.connector.channel.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.Status;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.connector.channel.api.implementation.CollectionApiController;
import org.mifos.connector.channel.api.implementation.TransferApiController;
import org.mifos.connector.channel.service.TestServices;
import org.mifos.connector.channel.zeebe.ZeebeProcessStarter;
import org.mifos.connector.common.worker.WorkerHarness;
import org.mifos.connector.exceptionmapper.GlobalExceptionMapper;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/**
 * PHEE-509: the payment endpoints answered 200 with a null transactionId when the start failed. The real controllers,
 * services and exception mapper run here, around a stand-in for Zeebe.
 */
class RouteFailureResponsesTest {

    private static final String TRANSFER = """
            {"payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"1"}},
             "payee":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"2"}},
             "amount":{"amount":"1","currency":"USD"}}""";
    private static final String COLLECTION = """
            {"payer":[{"key":"MSISDN","value":"1"},{"key":"ACCOUNTID","value":"2"}],"amount":{"amount":"1","currency":"USD"}}""";

    private final WorkerHarness zeebe = new WorkerHarness();
    private final ZeebeProcessStarter starter = spy(TestServices.starter(zeebe.client()));
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        TransferApiController transfer = new TransferApiController();
        ReflectionTestUtils.setField(transfer, "transfers", TestServices.transfers(starter));
        CollectionApiController collection = new CollectionApiController();
        ReflectionTestUtils.setField(collection, "collections", TestServices.collections(starter));
        ReflectionTestUtils.setField(collection, "objectMapper", new ObjectMapper());
        mvc = MockMvcBuilders.standaloneSetup(transfer, collection).setControllerAdvice(new GlobalExceptionMapper()).build();
    }

    @Test
    void aStartedTransferIs200WithItsTransactionId() throws Exception {
        MockHttpServletResponse response = call("/channel/transfer", TRANSFER);

        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getContentAsString()).contains((String) zeebe.started().getFirst().variables().get("transactionId"));
    }

    @Test
    void aValidationFailureIsTheRoutes400WithItsViolations() throws Exception {
        MockHttpServletResponse response = call("/channel/transfer", TRANSFER.replace("\"amount\":{", "\"other\":{"));

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getContentAsString()).contains("violations").contains("must not be null");
    }

    @Test
    void anUnknownTenantIs400OnEveryPaymentEndpoint() throws Exception {
        for (String[] endpoint : new String[][] { { "/channel/transfer", TRANSFER }, { "/channel/collection", COLLECTION } }) {
            MockHttpServletResponse response = call(endpoint[0], endpoint[1], "nobank");

            assertThat(response.getStatus()).as(endpoint[0]).isEqualTo(400);
            assertThat(response.getContentAsString()).as(endpoint[0]).contains("Missing or unknown Platform-TenantId");
        }
    }

    /** Requests Spring refuses before any handler runs keep their own status; nothing was started (PHEE-449). */
    @Test
    void aWrongMethodIs405NotOutcomeUnknown() throws Exception {
        MockHttpServletResponse response = mvc.perform(get("/channel/transfer")).andReturn().getResponse();

        assertThat(response.getStatus()).isEqualTo(405);
        assertThat(response.getHeader("Allow")).contains("POST");
        assertThat(response.getContentAsString()).contains("doesn't take that method").doesNotContain("outcome is unknown");
    }

    @Test
    void aBodyItCantTakeIsAClientErrorNotOutcomeUnknown() throws Exception {
        MockHttpServletResponse response = mvc.perform(post("/channel/transfer").contentType(MediaType.TEXT_PLAIN).content("x")).andReturn()
                .getResponse();

        assertThat(response.getStatus()).isBetween(400, 499);
        assertThat(response.getContentAsString()).doesNotContain("outcome is unknown");
    }

    @Test
    void anUnknownPathIs404() throws Exception {
        var response = new GlobalExceptionMapper().handleRefusedRequest(
                new org.springframework.web.servlet.resource.NoResourceFoundException(org.springframework.http.HttpMethod.GET,
                        "channel/nothing-here"));

        assertThat(response.getStatusCode().value()).isEqualTo(404);
        assertThat(response.getBody().getResponseDescription()).isEqualTo("No such endpoint");
    }

    @Test
    void anyOtherRouteFailureIs500() throws Exception {
        doThrow(new IllegalStateException("boom")).when(starter).startInboundTransactionZeebeWorkflow(any(), any(), any());

        MockHttpServletResponse response = call("/channel/collection", COLLECTION);

        assertThat(response.getStatus()).isEqualTo(500);
        // no exception class or message for the caller
        assertThat(response.getContentAsString()).contains("outcome is unknown").doesNotContain("IllegalState").doesNotContain("boom");
    }

    @Test
    void a200WithoutATransactionIdIsNotPassedOnAsSuccess() throws Exception {
        doReturn(null).when(starter).startZeebeWorkflow(any(), any(), any());

        MockHttpServletResponse response = call("/channel/transfer", TRANSFER);

        assertThat(response.getStatus()).isEqualTo(500);
        assertThat(response.getContentAsString()).contains("started no transaction");
    }

    @Test
    void invalidInputFoundBeforeTheWorkflowStartsIs400NotOutcomeUnknown() throws Exception {
        MockHttpServletResponse response = call("/channel/transfer", TRANSFER.replace("\"1\",\"currency\"", "\"a\",\"currency\""));

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getContentAsString()).contains("violations");
    }

    @Test
    void aZeebeErrorIsAnsweredByItsCode() throws Exception {
        // not deployed: certainly not created
        zeebe.failStarts(Status.Code.NOT_FOUND);
        assertThat(call("/channel/transfer", TRANSFER).getStatus()).isEqualTo(412);
        // a timeout may leave an instance behind: 5xx, outcome unknown (it was 412, "rejected", and was retried)
        zeebe.failStarts(Status.Code.DEADLINE_EXCEEDED);
        assertThat(call("/channel/transfer", TRANSFER).getStatus()).isEqualTo(504);
        zeebe.failStarts(Status.Code.RESOURCE_EXHAUSTED);
        assertThat(call("/channel/collection", COLLECTION).getStatus()).isEqualTo(503);
    }

    @Test
    void theUnknownTenantAnswerDoesNotEchoTheTenant() throws Exception {
        assertThat(call("/channel/transfer", TRANSFER, "nobank").getContentAsString()).doesNotContain("nobank");
    }

    @Test
    void anUnreadableBodyIs400() throws Exception {
        MockHttpServletResponse response = call("/channel/transfer", "{\"payer\":");

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getContentAsString()).doesNotContain("Unexpected end-of-input");
    }

    private MockHttpServletResponse call(String path, String body) throws Exception {
        return call(path, body, "greenbank");
    }

    private MockHttpServletResponse call(String path, String body, String tenant) throws Exception {
        return mvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content(body).header("Platform-TenantId", tenant)
                .header("X-CorrelationID", "c1")).andReturn().getResponse();
    }
}
