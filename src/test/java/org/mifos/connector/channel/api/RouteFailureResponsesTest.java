package org.mifos.connector.channel.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.impl.DefaultCamelContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.connector.channel.api.implementation.CollectionApiController;
import org.mifos.connector.channel.api.implementation.TransferApiController;
import org.mifos.connector.channel.camel.UnknownTenantException;
import org.mifos.connector.exceptionmapper.GlobalExceptionMapper;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/**
 * PHEE-509: the payment endpoints answered 200 with a null transactionId when their route failed, because the
 * controllers only looked for a Zeebe rejection. The real controllers and exception mapper run here, around a stub
 * route that plays each outcome.
 */
class RouteFailureResponsesTest {

    private static final String TRANSFER = """
            {"payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"1"}},
             "payee":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"2"}},
             "amount":{"amount":"1","currency":"USD"}}""";
    private static final String COLLECTION = """
            {"payer":[{"key":"MSISDN","value":"1"}],"amount":{"amount":"1","currency":"USD"}}""";

    private enum Outcome {
        STARTED, VALIDATION_400, BAD_AMOUNT, UNKNOWN_TENANT, OTHER_FAILURE, NO_TRANSACTION_ID, ZEEBE_NOT_DEPLOYED, ZEEBE_TIMEOUT, ZEEBE_BUSY
    }

    private volatile Outcome outcome;
    private CamelContext camel;
    private MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        camel = new DefaultCamelContext();
        camel.addRoutes(new RouteBuilder() {

            @Override
            public void configure() {
                // as ChannelRouteBuilder handles invalid input found before the workflow starts: a 400 status, the
                // exception left on the exchange (not handled), the properties cleared
                onException(NumberFormatException.class).process(e -> {
                    e.getIn().setBody("{\"violations\":[\"invalid request: NumberFormatException\"]}");
                    e.removeProperties("*");
                }).setHeader(Exchange.HTTP_RESPONSE_CODE, constant(400)).stop();
                for (String route : new String[] { "direct:post-transfer", "direct:post-collection" }) {
                    from(route).process(this::play);
                }
            }

            private void play(Exchange exchange) {
                switch (outcome) {
                    case STARTED -> exchange.getIn().setBody("{\"transactionId\":\"tx-1\"}");
                    case VALIDATION_400 -> {
                        // what the route's BeanValidationException handler leaves behind: the status and body, with
                        // the exception still on the exchange
                        exchange.getIn().setBody("{\"violations\":[\"amount --- must not be null\"]}");
                        exchange.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, 400);
                        exchange.setException(new IllegalArgumentException("bean validation"));
                    }
                    case UNKNOWN_TENANT -> throw new UnknownTenantException("nobank");
                    case OTHER_FAILURE -> throw new IllegalStateException("boom");
                    case NO_TRANSACTION_ID -> exchange.getIn().setBody("{\"transactionId\":null}");
                    case BAD_AMOUNT -> throw new NumberFormatException("Character a is neither a decimal digit number");
                    case ZEEBE_NOT_DEPLOYED -> throw new ClientStatusException(Status.NOT_FOUND, null);
                    case ZEEBE_TIMEOUT -> throw new ClientStatusException(Status.DEADLINE_EXCEEDED, null);
                    case ZEEBE_BUSY -> throw new ClientStatusException(Status.RESOURCE_EXHAUSTED, null);
                }
            }
        });
        camel.start();

        ObjectMapper objectMapper = new ObjectMapper();
        TransferApiController transfer = new TransferApiController();
        CollectionApiController collection = new CollectionApiController();
        for (Object controller : new Object[] { transfer, collection }) {
            ReflectionTestUtils.setField(controller, "producerTemplate", camel.createProducerTemplate());
            ReflectionTestUtils.setField(controller, "objectMapper", objectMapper);
        }
        mvc = MockMvcBuilders.standaloneSetup(transfer, collection).setControllerAdvice(new GlobalExceptionMapper()).build();
    }

    @AfterEach
    void tearDown() {
        camel.stop();
    }

    @Test
    void aStartedTransferIs200WithItsTransactionId() throws Exception {
        MockHttpServletResponse response = call("/channel/transfer", TRANSFER, Outcome.STARTED);

        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getContentAsString()).contains("tx-1");
    }

    @Test
    void aValidationFailureIsTheRoutes400WithItsViolations() throws Exception {
        MockHttpServletResponse response = call("/channel/transfer", TRANSFER, Outcome.VALIDATION_400);

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getContentAsString()).contains("violations").contains("must not be null");
    }

    @Test
    void anUnknownTenantIs400OnEveryPaymentEndpoint() throws Exception {
        for (String[] endpoint : new String[][] { { "/channel/transfer", TRANSFER }, { "/channel/collection", COLLECTION } }) {
            MockHttpServletResponse response = call(endpoint[0], endpoint[1], Outcome.UNKNOWN_TENANT);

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
        MockHttpServletResponse response = call("/channel/collection", COLLECTION, Outcome.OTHER_FAILURE);

        assertThat(response.getStatus()).isEqualTo(500);
        // no exception class or message for the caller
        assertThat(response.getContentAsString()).contains("outcome is unknown").doesNotContain("IllegalState").doesNotContain("boom");
    }

    @Test
    void a200WithoutATransactionIdIsNotPassedOnAsSuccess() throws Exception {
        MockHttpServletResponse response = call("/channel/transfer", TRANSFER, Outcome.NO_TRANSACTION_ID);

        assertThat(response.getStatus()).isEqualTo(500);
        assertThat(response.getContentAsString()).contains("started no transaction");
    }

    @Test
    void invalidInputFoundBeforeTheWorkflowStartsIs400NotOutcomeUnknown() throws Exception {
        MockHttpServletResponse response = call("/channel/transfer", TRANSFER, Outcome.BAD_AMOUNT);

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getContentAsString()).contains("violations");
    }

    @Test
    void aZeebeErrorIsAnsweredByItsCode() throws Exception {
        // not deployed: certainly not created
        assertThat(call("/channel/transfer", TRANSFER, Outcome.ZEEBE_NOT_DEPLOYED).getStatus()).isEqualTo(412);
        // a timeout may leave an instance behind: 5xx, outcome unknown (it was 412, "rejected", and was retried)
        assertThat(call("/channel/transfer", TRANSFER, Outcome.ZEEBE_TIMEOUT).getStatus()).isEqualTo(504);
        assertThat(call("/channel/collection", COLLECTION, Outcome.ZEEBE_BUSY).getStatus()).isEqualTo(503);
    }

    @Test
    void theUnknownTenantAnswerDoesNotEchoTheTenant() throws Exception {
        assertThat(call("/channel/transfer", TRANSFER, Outcome.UNKNOWN_TENANT).getContentAsString()).doesNotContain("nobank");
    }

    @Test
    void anUnreadableBodyIs400() throws Exception {
        MockHttpServletResponse response = call("/channel/transfer", "{\"payer\":", Outcome.STARTED);

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getContentAsString()).doesNotContain("Unexpected end-of-input");
    }

    private MockHttpServletResponse call(String path, String body, Outcome play) throws Exception {
        outcome = play;
        return mvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content(body).header("Platform-TenantId", "greenbank")
                .header("X-CorrelationID", "c1")).andReturn().getResponse();
    }
}
