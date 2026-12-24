package org.mifos.connector.channel.interceptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.Status;
import java.time.Duration;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.connector.channel.api.implementation.TransferApiController;
import org.mifos.connector.channel.config.ChannelRedisProperties;
import org.mifos.connector.channel.service.TestServices;
import org.mifos.connector.common.worker.WorkerHarness;
import org.mifos.connector.exceptionmapper.GlobalExceptionMapper;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/**
 * PHEE-518 through Spring MVC: the interceptor, {@link IdempotentResponseCapture} and {@link GlobalExceptionMapper}
 * around the real {@link TransferApiController} and its service, with a stand-in for Zeebe.
 */
class IdempotentTransferMvcTest {

    private static final String BODY = """
            {"payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"1"}},
             "payee":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"2"}},
             "amount":{"amount":"1","currency":"USD"}}""";

    private final RedisStandIn redis = new RedisStandIn();
    private final WorkerHarness zeebe = new WorkerHarness();
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        ObjectMapper objectMapper = new ObjectMapper();
        TransferApiController controller = new TransferApiController();
        ReflectionTestUtils.setField(controller, "transfers", TestServices.transfers(TestServices.starter(zeebe.client())));

        IdInterceptor interceptor = new IdInterceptor(new ChannelRedisProperties("localhost", 6379, "", 0, 30L,
                new ChannelRedisProperties.Idempotency(true, "clientCorrelationId_batch_tenant_api", Duration.ofHours(24), Set.of())));
        interceptor.store = new RedisIdempotencyStore(redis.template);
        ReflectionTestUtils.setField(interceptor, "apiList", Set.of("/channel/transfer"));

        mvc = MockMvcBuilders.standaloneSetup(controller).addInterceptors(interceptor)
                .setControllerAdvice(new IdempotentResponseCapture(objectMapper), new GlobalExceptionMapper()).build();
    }

    @Test
    void aRepeatedTransferStartsOneWorkflowAndGetsTheSameBytes() throws Exception {
        MockHttpServletResponse first = mvc.perform(transfer("c1")).andReturn().getResponse();
        MockHttpServletResponse repeat = mvc.perform(transfer("c1")).andReturn().getResponse();

        assertThat(first.getStatus()).isEqualTo(200);
        assertThat(repeat.getStatus()).isEqualTo(200);
        assertThat(repeat.getContentAsString()).isEqualTo(first.getContentAsString()).contains(transactionIdOfTheOnlyStart());
        assertThat(repeat.getHeader(IdInterceptor.REPLAY_HEADER)).isEqualTo("true");
        assertThat(zeebe.started()).hasSize(1);
    }

    @Test
    void aRejectedTransferReleasesItsClaimAndCanBeRetried() throws Exception {
        zeebe.failStarts(Status.Code.NOT_FOUND);
        assertThat(mvc.perform(transfer("c2")).andReturn().getResponse().getStatus()).isEqualTo(412);
        assertThat(redis.data).isEmpty();

        MockHttpServletResponse retry = mvc.perform(transfer("c2")).andReturn().getResponse();
        assertThat(retry.getStatus()).isEqualTo(200);
        assertThat(retry.getHeader(IdInterceptor.REPLAY_HEADER)).isNull();
        assertThat(zeebe.started()).hasSize(1);
    }

    private String transactionIdOfTheOnlyStart() {
        return (String) zeebe.started().getFirst().variables().get("transactionId");
    }

    private static MockHttpServletRequestBuilder transfer(String correlationId) {
        return post("/channel/transfer").contentType(MediaType.APPLICATION_JSON).content(BODY).header("Platform-TenantId", "greenbank")
                .header("X-CorrelationID", correlationId).header("X-BatchID", "b1");
    }
}
