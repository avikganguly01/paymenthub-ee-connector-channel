package org.mifos.connector.channel.interceptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.impl.DefaultCamelContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.connector.channel.api.implementation.TransferApiController;
import org.mifos.connector.channel.config.ChannelRedisProperties;
import org.mifos.connector.exceptionmapper.GlobalExceptionMapper;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/**
 * PHEE-518 through Spring MVC: the interceptor, {@link IdempotentResponseCapture} and {@link GlobalExceptionMapper}
 * around the real {@link TransferApiController}, with a stub {@code direct:post-transfer} route counting the workflows
 * it would start.
 */
class IdempotentTransferMvcTest {

    private static final String BODY = """
            {"payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"1"}},
             "payee":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"2"}},
             "amount":{"amount":"1","currency":"USD"}}""";

    private final RedisStandIn redis = new RedisStandIn();
    private final AtomicInteger workflowsStarted = new AtomicInteger();
    private volatile boolean zeebeRejects;
    private CamelContext camel;
    private MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        camel = new DefaultCamelContext();
        camel.addRoutes(new RouteBuilder() {

            @Override
            public void configure() {
                from("direct:post-transfer").process(exchange -> {
                    if (zeebeRejects) {
                        exchange.setProperty(Exchange.EXCEPTION_CAUGHT, new ClientStatusException(Status.NOT_FOUND, null));
                        return;
                    }
                    exchange.getIn().setBody("{\"transactionId\":\"tx-" + workflowsStarted.incrementAndGet() + "\"}");
                });
            }
        });
        camel.start();

        ObjectMapper objectMapper = new ObjectMapper();
        TransferApiController controller = new TransferApiController();
        ReflectionTestUtils.setField(controller, "producerTemplate", camel.createProducerTemplate());
        ReflectionTestUtils.setField(controller, "objectMapper", objectMapper);

        IdInterceptor interceptor = new IdInterceptor(new ChannelRedisProperties("localhost", 6379, "", 0, 30L,
                new ChannelRedisProperties.Idempotency(true, "clientCorrelationId_batch_tenant_api", Duration.ofHours(24), Set.of())));
        interceptor.store = new RedisIdempotencyStore(redis.template);
        ReflectionTestUtils.setField(interceptor, "apiList", Set.of("/channel/transfer"));

        mvc = MockMvcBuilders.standaloneSetup(controller).addInterceptors(interceptor)
                .setControllerAdvice(new IdempotentResponseCapture(objectMapper), new GlobalExceptionMapper()).build();
    }

    @AfterEach
    void tearDown() {
        camel.stop();
    }

    @Test
    void aRepeatedTransferStartsOneWorkflowAndGetsTheSameBytes() throws Exception {
        MockHttpServletResponse first = mvc.perform(transfer("c1")).andReturn().getResponse();
        MockHttpServletResponse repeat = mvc.perform(transfer("c1")).andReturn().getResponse();

        assertThat(first.getStatus()).isEqualTo(200);
        assertThat(repeat.getStatus()).isEqualTo(200);
        assertThat(repeat.getContentAsString()).isEqualTo(first.getContentAsString()).contains("tx-1");
        assertThat(repeat.getHeader(IdInterceptor.REPLAY_HEADER)).isEqualTo("true");
        assertThat(workflowsStarted).hasValue(1);
    }

    @Test
    void aRejectedTransferReleasesItsClaimAndCanBeRetried() throws Exception {
        zeebeRejects = true;
        assertThat(mvc.perform(transfer("c2")).andReturn().getResponse().getStatus()).isEqualTo(412);
        assertThat(redis.data).isEmpty();

        zeebeRejects = false;
        MockHttpServletResponse retry = mvc.perform(transfer("c2")).andReturn().getResponse();
        assertThat(retry.getStatus()).isEqualTo(200);
        assertThat(retry.getHeader(IdInterceptor.REPLAY_HEADER)).isNull();
        assertThat(workflowsStarted).hasValue(1);
    }

    private static MockHttpServletRequestBuilder transfer(String correlationId) {
        return post("/channel/transfer").contentType(MediaType.APPLICATION_JSON).content(BODY).header("Platform-TenantId", "greenbank")
                .header("X-CorrelationID", correlationId).header("X-BatchID", "b1");
    }
}
