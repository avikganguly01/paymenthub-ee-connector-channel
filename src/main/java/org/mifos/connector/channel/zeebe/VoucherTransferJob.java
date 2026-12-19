package org.mifos.connector.channel.zeebe;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mifos.connector.channel.camel.config.CamelProperties.CLIENTCORRELATIONID;
import static org.mifos.connector.channel.camel.config.CamelProperties.PAYEE_DFSP_ID;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.api.response.ActivatedJob;
import io.camunda.zeebe.client.api.worker.JobClient;
import io.camunda.zeebe.client.api.worker.JobHandler;
import java.util.Map;
import java.util.UUID;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.mifos.connector.channel.api.implementation.RouteResults;
import org.mifos.connector.channel.gsma_api.GsmaP2PResponseDto;
import org.mifos.connector.channel.interceptor.IdInterceptor;
import org.mifos.connector.channel.interceptor.IdInterceptor.Claim;
import org.mifos.connector.channel.utils.Headers;
import org.mifos.connector.channel.utils.SpringWrapperUtil;
import org.mifos.connector.exceptionmapper.RouteFailedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@code call-transfer-API}: starts the transfer that pays a redeemed voucher (vouchers' {@code redeem_and_pay_voucher}
 * workflow), at the payer's bank (PHEE-578).
 *
 * <p>
 * The job ends one of three ways:
 * </p>
 * <ul>
 * <li>the transfer started: the job completes with {@value #TRANSFER_STARTED} true and
 * {@code clientCorrelationId};</li>
 * <li>nothing was started (the workflow's variables can't make a transfer, or the payer's bank answered a 4xx): the job
 * completes with {@value #TRANSFER_STARTED} false and {@value #TRANSFER_FAILURE_REASON}, for the workflow to tell the
 * voucher's owner;</li>
 * <li>the outcome is unknown (a 5xx, or the route failed): the job fails to an incident. Retrying it is safe.</li>
 * </ul>
 *
 * <p>
 * Zeebe delivers a job at least once. The transfer's {@code clientCorrelationId} comes from the process instance, so
 * every run of the job uses the same one, and it is claimed through the transfer API's idempotency check
 * ({@link IdInterceptor}, PHEE-518) before the transfer starts: a repeat gets the first run's answer and starts
 * nothing. Each run made a new random ID, so a re-delivered job paid the voucher twice.
 * </p>
 */
final class VoucherTransferJob implements JobHandler {

    static final String JOB_TYPE = "call-transfer-API";
    static final String TRANSFER_STARTED = "transferStarted";
    static final String TRANSFER_FAILURE_REASON = "transferFailureReason";
    static final String CLIENT_CORRELATION_ID = "clientCorrelationId";

    /**
     * The transfer API's path: a voucher's transfer and an API request with the same tenant and ID are one transfer.
     */
    static final String TRANSFER_API = "/channel/transfer";

    private static final Logger LOGGER = LoggerFactory.getLogger(VoucherTransferJob.class);

    private final ProducerTemplate producerTemplate;
    private final ObjectMapper objectMapper;
    private final IdInterceptor idempotency;

    VoucherTransferJob(ProducerTemplate producerTemplate, ObjectMapper objectMapper, IdInterceptor idempotency) {
        this.producerTemplate = producerTemplate;
        this.objectMapper = objectMapper;
        this.idempotency = idempotency;
    }

    /** The transfer's client correlation ID: the same for every run of the job in one process instance. */
    static String correlationId(long processInstanceKey) {
        return UUID.nameUUIDFromBytes(("voucher-transfer:" + processInstanceKey).getBytes(UTF_8)).toString();
    }

    @Override
    public void handle(JobClient client, ActivatedJob job) throws JsonProcessingException {
        LOGGER.info("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
        Map<String, Object> variables = job.getVariablesAsMap();
        String correlationId = correlationId(job.getProcessInstanceKey());
        String payerTenant;
        String requestBody;
        try {
            payerTenant = VoucherTransfer.payerTenant(variables);
            requestBody = objectMapper.writeValueAsString(VoucherTransfer.request(variables));
        } catch (IllegalStateException | JsonProcessingException unusable) {
            notStarted(client, job, unusable.getMessage());
            return;
        }

        boolean guarded = idempotency.enabled();
        Claim claim = guarded ? idempotency.claim(payerTenant, correlationId, null, TRANSFER_API) : null;
        switch (claim) {
            case null -> LOGGER.warn(
                    "call-transfer-API job {}: redis.idempotency is off, so a repeat of this job would start a second " + "transfer",
                    job.getKey());
            case Claim.Claimed claimed -> LOGGER.debug("call-transfer-API job {} claimed {}", job.getKey(), claimed.key());
            case Claim.Answered answered -> {
                LOGGER.info("call-transfer-API job {}: the transfer with {} {} was already started; not started again", job.getKey(),
                        CLIENTCORRELATIONID, correlationId);
                started(client, job, correlationId);
                return;
            }
            case Claim.Pending pending -> {
                outcomeUnknown(client, job, correlationId, guarded,
                        "another run of this job is starting it, or an earlier run ended without an answer and its claim is kept "
                                + "until redis.idempotency.pendingTimeout; if the transfer didn't start, delete its idempotency key, then retry");
                return;
            }
            case Claim.Released released -> {
                outcomeUnknown(client, job, correlationId, guarded, "another run of this job has just finished");
                return;
            }
            case Claim.Used used -> {
                outcomeUnknown(client, job, correlationId, guarded, "its correlation ID was used before, with no answer kept");
                return;
            }
        }

        Headers headers = new Headers.HeaderBuilder().addHeader("Platform-TenantId", payerTenant)
                .addHeader(PAYEE_DFSP_ID, VoucherTransfer.payeeBank(variables)).addHeader(CLIENTCORRELATIONID, correlationId).build();
        Exchange exchange = SpringWrapperUtil.getDefaultWrappedExchange(producerTemplate.getCamelContext(), headers, requestBody);
        producerTemplate.send("direct:post-transfer", exchange);

        GsmaP2PResponseDto response;
        try {
            response = RouteResults.transactionStarted(exchange, objectMapper);
        } catch (RouteFailedException failed) {
            // RouteResults: a 4xx means nothing was started, a 5xx that the outcome is unknown
            if (failed.status() < 500) {
                // the job completes first, then the claim is released: if the completion fails, the claim is kept, so
                // a run of the job that is activated again can't start a transfer while this one reports none started
                notStarted(client, job, transferRefusal(failed));
                settle(claim, failed.status(), failed.body(), null);
            } else {
                settle(claim, failed.status(), failed.body(), null);
                outcomeUnknown(client, job, correlationId, guarded,
                        "the payer's bank answered HTTP " + failed.status() + ": " + failed.body());
            }
            return;
        } catch (JsonProcessingException | RuntimeException unreadable) {
            settle(claim, 500, "", unreadable);
            outcomeUnknown(client, job, correlationId, guarded, "its answer couldn't be read: " + unreadable.getMessage());
            return;
        }
        settle(claim, 200, objectMapper.writeValueAsString(response), null);
        started(client, job, correlationId);
    }

    /** The reason given for a transfer the payer's bank refused: the status and the route's answer. */
    static String transferRefusal(RouteFailedException refused) {
        return "The payer's bank refused the voucher transfer (HTTP " + refused.status() + "): " + refused.body();
    }

    private void settle(Claim claim, int status, String body, Exception failure) {
        if (claim instanceof Claim.Claimed claimed) {
            idempotency.settle(claimed, status, body, failure);
        }
    }

    private static void started(JobClient client, ActivatedJob job, String correlationId) {
        client.newCompleteCommand(job.getKey()).variables(Map.of(TRANSFER_STARTED, true, CLIENT_CORRELATION_ID, correlationId)).send()
                .join();
    }

    private static void notStarted(JobClient client, ActivatedJob job, String reason) {
        LOGGER.warn("call-transfer-API job {}: the voucher transfer wasn't started: {}", job.getKey(), reason);
        client.newCompleteCommand(job.getKey()).variables(Map.of(TRANSFER_STARTED, false, TRANSFER_FAILURE_REASON, reason)).send().join();
    }

    /**
     * The incident's message. A retry is guarded only while the claim is kept in Redis
     * ({@code redis.idempotency.pendingTimeout} after an unknown outcome), so the operator checks for the transfer
     * first.
     */
    static String outcomeUnknownMessage(String correlationId, boolean guarded, String why) {
        String check = "The voucher transfer's outcome is unknown (" + why + "). It may have started: before retrying, look up the "
                + "transfer with " + CLIENTCORRELATIONID + " " + correlationId + " in operations. ";
        if (!guarded) {
            return check + "redis.idempotency is off, so a retry starts a new transfer: retry only if no transfer exists.";
        }
        return check + "A retry uses the same " + CLIENTCORRELATIONID + " and starts nothing while the claim on it is kept "
                + "(redis.idempotency.pendingTimeout after the failure); once it has expired, a retry starts a new transfer, so "
                + "retry only if no transfer exists.";
    }

    private static void outcomeUnknown(JobClient client, ActivatedJob job, String correlationId, boolean guarded, String why) {
        String message = outcomeUnknownMessage(correlationId, guarded, why);
        LOGGER.error("call-transfer-API job {}: {}", job.getKey(), message);
        client.newFailCommand(job.getKey()).retries(0).errorMessage(message).send().join();
    }
}
