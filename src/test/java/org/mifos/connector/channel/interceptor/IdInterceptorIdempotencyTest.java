package org.mifos.connector.channel.interceptor;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.connector.channel.config.ChannelRedisProperties;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * PHEE-518: the check was hasKey then set, so two requests with the same X-CorrelationID could both start a transfer;
 * the key was written before the workflow started and kept for 30 days, so a request that failed could not be retried;
 * and a repeat got 400, so a re-delivered bulk init-sub-batch job marked a sub-batch failed although its transfers had
 * been started.
 */
class IdInterceptorIdempotencyTest {

    private static final String KEY = "c1_greenbank_/channel/transfer";

    private final RedisStandIn redisStandIn = new RedisStandIn();

    private final Map<String, String> redis = redisStandIn.data;

    private IdInterceptor interceptor;

    @BeforeEach
    void setUp() {
        interceptor = new IdInterceptor(new ChannelRedisProperties("localhost", 6379, "", 0, 30L,
                new ChannelRedisProperties.Idempotency(true, "clientCorrelationId_batch_tenant_api", Duration.ofHours(24))));
        interceptor.store = new RedisIdempotencyStore(redisStandIn.template);
        ReflectionTestUtils.setField(interceptor, "apiList", Set.of("/channel/transfer"));
    }

    @Test
    void aRepeatOfACompletedTransferGetsTheOriginalTransactionId() throws Exception {
        MockHttpServletRequest first = request();
        assertThat(interceptor.preHandle(first, new MockHttpServletResponse(), null)).isTrue();
        first.setAttribute(IdInterceptor.RESPONSE_BODY, "{\"transactionId\":\"tx-1\"}");
        interceptor.afterCompletion(first, new MockHttpServletResponse(), null, null);

        MockHttpServletResponse repeat = new MockHttpServletResponse();
        assertThat(interceptor.preHandle(request(), repeat, null)).isFalse();
        assertThat(repeat.getStatus()).isEqualTo(200);
        assertThat(repeat.getContentAsString()).isEqualTo("{\"transactionId\":\"tx-1\"}");
        assertThat(repeat.getHeader(IdInterceptor.REPLAY_HEADER)).isEqualTo("true");
    }

    @Test
    void aRepeatIsReplayedFromTheMemoryStore() throws Exception {
        interceptor.store = new MemoryIdempotencyStore(Clock.systemUTC(), 10);
        MockHttpServletRequest first = request();
        assertThat(interceptor.preHandle(first, new MockHttpServletResponse(), null)).isTrue();
        first.setAttribute(IdInterceptor.RESPONSE_BODY, "{\"transactionId\":\"tx-1\"}");
        interceptor.afterCompletion(first, new MockHttpServletResponse(), null, null);

        MockHttpServletResponse repeat = new MockHttpServletResponse();
        assertThat(interceptor.preHandle(request(), repeat, null)).isFalse();
        assertThat(repeat.getStatus()).isEqualTo(200);
        assertThat(repeat.getContentAsString()).isEqualTo("{\"transactionId\":\"tx-1\"}");
        assertThat(repeat.getHeader(IdInterceptor.REPLAY_HEADER)).isEqualTo("true");
    }

    @Test
    void aRepeatWhileTheFirstIsRunningGets409AndDoesNotProceed() throws Exception {
        assertThat(interceptor.preHandle(request(), new MockHttpServletResponse(), null)).isTrue();

        MockHttpServletResponse repeat = new MockHttpServletResponse();
        assertThat(interceptor.preHandle(request(), repeat, null)).isFalse();
        assertThat(repeat.getStatus()).isEqualTo(409);
    }

    @Test
    void aRejectedRequestReleasesItsClaimSoTheCallerCanRetry() throws Exception {
        MockHttpServletRequest first = request();
        assertThat(interceptor.preHandle(first, new MockHttpServletResponse(), null)).isTrue();
        MockHttpServletResponse rejected = new MockHttpServletResponse();
        rejected.setStatus(400);
        interceptor.afterCompletion(first, rejected, null, null);

        assertThat(redis).doesNotContainKey(KEY);
        assertThat(interceptor.preHandle(request(), new MockHttpServletResponse(), null)).isTrue();
    }

    @Test
    void aFiveHundredLeavesTheClaimPendingBecauseTheTransferMayHaveStarted() throws Exception {
        MockHttpServletRequest first = request();
        interceptor.preHandle(first, new MockHttpServletResponse(), null);
        MockHttpServletResponse timedOut = new MockHttpServletResponse();
        timedOut.setStatus(504);
        interceptor.afterCompletion(first, timedOut, null, null);

        assertThat(redis.get(KEY)).startsWith(IdInterceptor.PENDING);
        MockHttpServletResponse repeat = new MockHttpServletResponse();
        assertThat(interceptor.preHandle(request(), repeat, null)).isFalse();
        assertThat(repeat.getStatus()).isEqualTo(409);
    }

    @Test
    void aThrownExceptionAlsoLeavesTheClaimPending() throws Exception {
        MockHttpServletRequest first = request();
        interceptor.preHandle(first, new MockHttpServletResponse(), null);
        interceptor.afterCompletion(first, new MockHttpServletResponse(), null, new IllegalStateException("zeebe down"));

        assertThat(redis.get(KEY)).startsWith(IdInterceptor.PENDING);
    }

    @Test
    void aKeyWrittenBeforeThisChangeIsStillRejectedAsBefore() throws Exception {
        redis.put(KEY, "c1"); // the old value: the correlation id itself

        MockHttpServletResponse repeat = new MockHttpServletResponse();
        assertThat(interceptor.preHandle(request(), repeat, null)).isFalse();
        assertThat(repeat.getStatus()).isEqualTo(400);
        assertThat(redis).containsEntry(KEY, "c1");
    }

    @Test
    void withTheShippedTenantWideKeyARequestIdReusedInAnotherBatchIsAnsweredFromTheFirstPayment() throws Exception {
        // #156: the shipped key is per tenant, so the same CSV uploaded twice (two batches) pays once
        IdInterceptor tenantWide = new IdInterceptor(new ChannelRedisProperties("localhost", 6379, "", 0, 30L,
                new ChannelRedisProperties.Idempotency(true, "clientCorrelationId_tenant_api", Duration.ofHours(24))));
        tenantWide.store = new RedisIdempotencyStore(redisStandIn.template);
        ReflectionTestUtils.setField(tenantWide, "apiList", Set.of("/channel/transfer"));
        MockHttpServletRequest first = request();
        first.addHeader("X-BatchID", "batch-1");
        tenantWide.preHandle(first, new MockHttpServletResponse(), null);
        first.setAttribute(IdInterceptor.RESPONSE_BODY, "{\"transactionId\":\"tx-1\"}");
        tenantWide.afterCompletion(first, new MockHttpServletResponse(), null, null);

        MockHttpServletRequest otherBatch = request();
        otherBatch.addHeader("X-BatchID", "batch-2");
        MockHttpServletResponse repeat = new MockHttpServletResponse();
        assertThat(tenantWide.preHandle(otherBatch, repeat, null)).isFalse();
        assertThat(repeat.getContentAsString()).isEqualTo("{\"transactionId\":\"tx-1\"}");
        assertThat(redis).containsKey(KEY);
    }

    @Test
    void theBatchIdIsPartOfTheKeySoARequestIdReusedInAnotherBatchIsNotARepeat() throws Exception {
        MockHttpServletRequest first = request();
        first.addHeader("X-BatchID", "batch-1");
        interceptor.preHandle(first, new MockHttpServletResponse(), null);
        first.setAttribute(IdInterceptor.RESPONSE_BODY, "{\"transactionId\":\"tx-1\"}");
        interceptor.afterCompletion(first, new MockHttpServletResponse(), null, null);
        assertThat(redis).containsKey("c1_batch-1_greenbank_/channel/transfer");

        MockHttpServletRequest otherBatch = request();
        otherBatch.addHeader("X-BatchID", "batch-2");
        assertThat(interceptor.preHandle(otherBatch, new MockHttpServletResponse(), null)).isTrue();
    }

    @Test
    void aHandedOffRowPaidAgainInASecondCreditingBatchIsARepeat() throws Exception {
        // PHEE-486: the two crediting batches have their own sub-batch IDs, but the same programme batch
        MockHttpServletRequest first = request();
        first.addHeader("X-BatchID", "crediting-sub-1");
        first.addHeader("X-Program-Batch-ID", "programme-1");
        interceptor.preHandle(first, new MockHttpServletResponse(), null);
        first.setAttribute(IdInterceptor.RESPONSE_BODY, "{\"transactionId\":\"tx-1\"}");
        interceptor.afterCompletion(first, new MockHttpServletResponse(), null, null);
        assertThat(redis).containsKey("c1_programme-1_greenbank_/channel/transfer");

        MockHttpServletRequest again = request();
        again.addHeader("X-BatchID", "crediting-sub-2");
        again.addHeader("X-Program-Batch-ID", "programme-1");
        MockHttpServletResponse repeat = new MockHttpServletResponse();
        assertThat(interceptor.preHandle(again, repeat, null)).isFalse();
        assertThat(repeat.getContentAsString()).isEqualTo("{\"transactionId\":\"tx-1\"}");
    }

    @Test
    void a200WithoutATransactionIdIsNotKept() throws Exception {
        // the controllers answer 200 {"transactionId":null} when their route failed (PHEE-509)
        MockHttpServletRequest first = request();
        interceptor.preHandle(first, new MockHttpServletResponse(), null);
        first.setAttribute(IdInterceptor.RESPONSE_BODY, "{\"transactionId\":null}");
        interceptor.afterCompletion(first, new MockHttpServletResponse(), null, null);

        assertThat(redis).doesNotContainKey(KEY);
    }

    @Test
    void aRequestWhoseClaimWasTakenOverDoesNotOverwriteOrReleaseIt() throws Exception {
        MockHttpServletRequest first = request();
        interceptor.preHandle(first, new MockHttpServletResponse(), null);
        // first's claim expired and another request claimed the key
        redis.put(KEY, IdInterceptor.PENDING + "someone-else");

        first.setAttribute(IdInterceptor.RESPONSE_BODY, "{\"transactionId\":\"tx-1\"}");
        interceptor.afterCompletion(first, new MockHttpServletResponse(), null, null);
        assertThat(redis).containsEntry(KEY, IdInterceptor.PENDING + "someone-else");

        MockHttpServletResponse failed = new MockHttpServletResponse();
        failed.setStatus(400);
        interceptor.afterCompletion(first, failed, null, null);
        assertThat(redis).containsEntry(KEY, IdInterceptor.PENDING + "someone-else");
    }

    private static MockHttpServletRequest request() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/channel/transfer");
        request.addHeader("X-CorrelationID", "c1");
        request.addHeader("Platform-TenantId", "greenbank");
        return request;
    }
}
