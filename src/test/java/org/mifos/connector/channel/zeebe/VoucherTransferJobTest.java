package org.mifos.connector.channel.zeebe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.api.ZeebeFuture;
import io.camunda.zeebe.client.api.command.CompleteJobCommandStep1;
import io.camunda.zeebe.client.api.command.FailJobCommandStep1;
import io.camunda.zeebe.client.api.command.FailJobCommandStep1.FailJobCommandStep2;
import io.camunda.zeebe.client.api.response.ActivatedJob;
import io.camunda.zeebe.client.api.worker.JobClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.impl.DefaultCamelContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.connector.channel.config.ChannelRedisProperties;
import org.mifos.connector.channel.interceptor.IdInterceptor;
import org.mifos.connector.channel.interceptor.RedisIdempotencyStore;
import org.mifos.connector.channel.interceptor.RedisStandIn;
import org.mockito.ArgumentCaptor;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * PHEE-578: the call-transfer-API job, against a stub {@code direct:post-transfer} route that records the transfers it
 * would start. Each run of the job made a new random correlation ID, so a re-delivered job paid the voucher twice, and
 * every failure was an incident, also when nothing had been started.
 */
class VoucherTransferJobTest {

    private static final long PROCESS_INSTANCE = 2251799813685249L;

    private final RedisStandIn redis = new RedisStandIn();
    private final AtomicInteger transfersStarted = new AtomicInteger();
    private final List<Map<String, Object>> headersSeen = new ArrayList<>();
    private volatile int answerStatus;
    private volatile RuntimeException routeFailure;
    private CamelContext camel;
    private VoucherTransferJob handler;
    private IdInterceptor idempotency;

    @BeforeEach
    void setUp() throws Exception {
        camel = new DefaultCamelContext();
        camel.addRoutes(new RouteBuilder() {

            @Override
            public void configure() {
                from("direct:post-transfer").process(exchange -> {
                    headersSeen.add(new HashMap<>(exchange.getIn().getHeaders()));
                    if (routeFailure != null) {
                        throw routeFailure;
                    }
                    if (answerStatus != 0) {
                        exchange.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, answerStatus);
                        exchange.getIn().setBody("{\"error\":\"refused\"}");
                        return;
                    }
                    exchange.getIn().setBody("{\"transactionId\":\"tx-" + transfersStarted.incrementAndGet() + "\"}");
                });
            }
        });
        camel.start();
        idempotency = new IdInterceptor(new ChannelRedisProperties("localhost", 6379, "", 0, 30L,
                new ChannelRedisProperties.Idempotency(true, "clientCorrelationId_tenant_api", Duration.ofHours(24), Set.of())));
        idempotency.store = new RedisIdempotencyStore(redis.template);
        handler = new VoucherTransferJob(camel.createProducerTemplate(), new ObjectMapper(), idempotency);
    }

    @AfterEach
    void tearDown() {
        camel.stop();
    }

    @Test
    void startsTheTransferAtThePayersBankToThePayeesBank() throws Exception {
        Job job = new Job();
        handler.handle(job.client, job.activated);

        assertThat(headersSeen).hasSize(1);
        assertThat(headersSeen.get(0)).containsEntry("Platform-TenantId", "greenbank").containsEntry("X-PayeeDFSP-ID", "bluebank")
                .containsEntry("X-CorrelationID", VoucherTransferJob.correlationId(PROCESS_INSTANCE));
    }

    @Test
    void aStartedTransferCompletesWithTheStableCorrelationId() throws Exception {
        Job job = new Job();
        handler.handle(job.client, job.activated);

        assertThat(job.completedWith()).containsEntry("transferStarted", true).containsEntry("clientCorrelationId",
                VoucherTransferJob.correlationId(PROCESS_INSTANCE));
        assertThat(VoucherTransferJob.correlationId(PROCESS_INSTANCE)).isEqualTo(VoucherTransferJob.correlationId(PROCESS_INSTANCE))
                .isNotEqualTo(VoucherTransferJob.correlationId(PROCESS_INSTANCE + 1));
        verify(job.complete).send();
        verify(job.client, never()).newFailCommand(anyLong());
    }

    @Test
    void theSameProcessInstanceRunTwiceStartsOneTransfer() throws Exception {
        Job first = new Job();
        handler.handle(first.client, first.activated);
        Job redelivered = new Job();
        handler.handle(redelivered.client, redelivered.activated);

        assertThat(transfersStarted).hasValue(1);
        assertThat(headersSeen).hasSize(1);
        assertThat(redelivered.completedWith()).containsEntry("transferStarted", true).containsEntry("clientCorrelationId",
                VoucherTransferJob.correlationId(PROCESS_INSTANCE));
    }

    @Test
    void aRunWhileTheFirstIsStillStartingItStartsNothingAndIsAnIncident() throws Exception {
        IdInterceptor.Claim claim = idempotency.claim("greenbank", VoucherTransferJob.correlationId(PROCESS_INSTANCE), null,
                VoucherTransferJob.TRANSFER_API);
        assertThat(claim).isInstanceOf(IdInterceptor.Claim.Claimed.class);

        Job job = new Job();
        handler.handle(job.client, job.activated);

        assertThat(headersSeen).isEmpty();
        assertThat(job.failedWith()).contains("outcome is unknown").contains("look up the transfer").contains("pendingTimeout");
    }

    @Test
    void aRefusalCompletesWithTheReasonAndCanBeStartedAgain() throws Exception {
        answerStatus = 400;
        Job job = new Job();
        handler.handle(job.client, job.activated);

        assertThat(job.completedWith()).containsEntry("transferStarted", false).containsKey("transferFailureReason");
        assertThat((String) job.completedWith().get("transferFailureReason")).contains("HTTP 400").contains("refused");
        verify(job.client, never()).newFailCommand(anyLong());
        assertThat(redis.data).isEmpty();
    }

    @Test
    void variablesThatCantMakeATransferCompleteWithTheReasonAndStartNothing() throws Exception {
        Job job = new Job();
        job.variables.remove("initiatorFspId");
        handler.handle(job.client, job.activated);

        assertThat(headersSeen).isEmpty();
        assertThat(job.completedWith()).containsEntry("transferStarted", false);
        assertThat((String) job.completedWith().get("transferFailureReason")).contains("initiatorFspId");
    }

    @Test
    void anAccountNumberAtAnotherBankCompletesAsNotStarted() throws Exception {
        Job job = new Job();
        job.variables.put("payeePartyIdType", "ACCOUNT_ID");
        handler.handle(job.client, job.activated);

        assertThat(headersSeen).isEmpty();
        assertThat(job.completedWith()).containsEntry("transferStarted", false);
    }

    @Test
    void aFiveHundredIsAnIncidentAndARetryStartsNothing() throws Exception {
        answerStatus = 504;
        Job job = new Job();
        handler.handle(job.client, job.activated);

        verify(job.failRetries).retries(0);
        assertThat(job.failedWith()).contains("outcome is unknown").contains(VoucherTransferJob.correlationId(PROCESS_INSTANCE));
        verify(job.client, never()).newCompleteCommand(anyLong());

        answerStatus = 0;
        Job retried = new Job();
        handler.handle(retried.client, retried.activated);
        assertThat(headersSeen).hasSize(1);
        assertThat(transfersStarted).hasValue(0);
        assertThat(retried.failedWith()).contains("outcome is unknown");
    }

    @Test
    void aFailedRouteIsAnIncident() throws Exception {
        routeFailure = new IllegalStateException("connection reset");
        Job job = new Job();
        handler.handle(job.client, job.activated);

        verify(job.failRetries).retries(0);
        assertThat(job.failedWith()).contains("outcome is unknown");
        verify(job.client, never()).newCompleteCommand(anyLong());
    }

    @Test
    void theJobsKeyIsTheKeyTheHttpTransferApiUses() throws Exception {
        Job job = new Job();
        handler.handle(job.client, job.activated);

        // an HTTP POST /channel/transfer with the same correlation ID and tenant finds the voucher's transfer and is
        // answered with it, not started again: the two are one transfer
        ReflectionTestUtils.setField(idempotency, "apiList", Set.of(VoucherTransferJob.TRANSFER_API));
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/channel/transfer");
        request.addHeader("X-CorrelationID", VoucherTransferJob.correlationId(PROCESS_INSTANCE));
        request.addHeader("Platform-TenantId", "greenbank");
        MockHttpServletResponse response = new MockHttpServletResponse();

        assertThat(idempotency.preHandle(request, response, null)).isFalse();
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getContentAsString()).contains("tx-1");
    }

    @Test
    void aTransferStartedThroughTheHttpApiIsNotStartedAgain() throws Exception {
        IdInterceptor.Claim claim = idempotency.claim("greenbank", VoucherTransferJob.correlationId(PROCESS_INSTANCE), null,
                VoucherTransferJob.TRANSFER_API);
        idempotency.settle((IdInterceptor.Claim.Claimed) claim, 200, "{\"transactionId\":\"tx-http\"}", null);

        Job job = new Job();
        handler.handle(job.client, job.activated);

        assertThat(headersSeen).isEmpty();
        assertThat(job.completedWith()).containsEntry("transferStarted", true);
    }

    @Test
    void aCorrelationIdUsedBeforeWithNoAnswerKeptIsAnIncident() throws Exception {
        // a key written before PHEE-518 holds only the correlation ID
        idempotency.claim("greenbank", VoucherTransferJob.correlationId(PROCESS_INSTANCE), null, VoucherTransferJob.TRANSFER_API);
        redis.data.replaceAll((key, value) -> VoucherTransferJob.correlationId(PROCESS_INSTANCE));

        Job job = new Job();
        handler.handle(job.client, job.activated);

        assertThat(headersSeen).isEmpty();
        assertThat(job.failedWith()).contains("used before");
    }

    @Test
    void withIdempotencyOffTheTransferStartsAndTheIncidentTextSaysARetryIsNotGuarded() throws Exception {
        IdInterceptor off = new IdInterceptor(new ChannelRedisProperties("localhost", 6379, "", 0, 30L,
                new ChannelRedisProperties.Idempotency(false, "clientCorrelationId_tenant_api", Duration.ofHours(24), Set.of())));
        off.store = new RedisIdempotencyStore(redis.template);
        VoucherTransferJob unguarded = new VoucherTransferJob(camel.createProducerTemplate(), new ObjectMapper(), off);

        Job job = new Job();
        unguarded.handle(job.client, job.activated);
        assertThat(transfersStarted).hasValue(1);
        assertThat(job.completedWith()).containsEntry("transferStarted", true);
        assertThat(redis.data).isEmpty();

        answerStatus = 504;
        Job failed = new Job();
        unguarded.handle(failed.client, failed.activated);
        assertThat(failed.failedWith()).contains("redis.idempotency is off").contains("retry only if no transfer exists");
    }

    @Test
    void aRefusalWhoseCompletionFailsKeepsTheClaim() throws Exception {
        answerStatus = 400;
        Job job = new Job();
        ZeebeFuture<?> rejected = mock(ZeebeFuture.class);
        when(rejected.join()).thenThrow(new IllegalStateException("job no longer activated"));
        doReturn(rejected).when(job.complete).send();

        assertThatThrownBy(() -> handler.handle(job.client, job.activated)).hasMessageContaining("no longer activated");
        // released only after the job completed: a run activated again can't start a transfer meanwhile
        assertThat(redis.data).hasSize(1);
    }

    /** A job with what vouchers' redeem workflow holds after the account lookup, and a JobClient that records. */
    private static final class Job {

        final Map<String, Object> variables = new HashMap<>(Map.of("initiatorFspId", "greenbank", "partyLookupFspId", "bluebank",
                "payerIdentifierType", "ACCOUNT_ID", "payerIdentifier", "000000001", "payeePartyIdType", "MSISDN", "payeePartyId",
                "254700000002", "amount", "100", "currency", "USD"));
        final ActivatedJob activated = mock(ActivatedJob.class);
        final JobClient client = mock(JobClient.class);
        final CompleteJobCommandStep1 complete = mock(CompleteJobCommandStep1.class);
        final FailJobCommandStep1 failRetries = mock(FailJobCommandStep1.class);
        final FailJobCommandStep2 fail = mock(FailJobCommandStep2.class);

        @SuppressWarnings("unchecked")
        Job() {
            when(activated.getKey()).thenReturn(42L);
            when(activated.getType()).thenReturn("call-transfer-API");
            when(activated.getProcessInstanceKey()).thenReturn(PROCESS_INSTANCE);
            when(activated.getVariablesAsMap()).thenAnswer(call -> new HashMap<>(variables));
            when(client.newCompleteCommand(anyLong())).thenReturn(complete);
            when(complete.variables(anyMap())).thenReturn(complete);
            when(complete.send()).thenReturn(mock(ZeebeFuture.class));
            when(client.newFailCommand(anyLong())).thenReturn(failRetries);
            when(failRetries.retries(anyInt())).thenReturn(fail);
            when(fail.errorMessage(anyString())).thenReturn(fail);
            when(fail.send()).thenReturn(mock(ZeebeFuture.class));
        }

        @SuppressWarnings("unchecked")
        Map<String, Object> completedWith() {
            ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
            verify(complete).variables(captor.capture());
            return captor.getValue();
        }

        String failedWith() {
            ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
            verify(fail).errorMessage(captor.capture());
            return captor.getValue();
        }
    }
}
