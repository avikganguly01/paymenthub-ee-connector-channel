package org.mifos.connector.channel.zeebe;

import static org.mifos.connector.channel.zeebe.ZeebeVariables.CHANNEL_REQUEST;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.ERROR_INFORMATION;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.TRANSACTION_ID;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.TRANSACTION_VALID;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.TRANSFER_CREATE_FAILED;
import static org.mifos.connector.common.mojaloop.type.ErrorCode.fromCode;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import jakarta.annotation.PostConstruct;
import java.time.Duration;
import java.util.Map;
import org.json.JSONException;
import org.json.JSONObject;
import org.mifos.connector.channel.config.ZeebeProperties;
import org.mifos.connector.channel.interceptor.IdInterceptor;
import org.mifos.connector.channel.service.TransferService;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.worker.JobVariables;
import org.mifos.connector.common.worker.Step;
import org.mifos.connector.common.worker.StepHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class ZeebeWorkers {

    /** How many workers {@link #setupWorkers} opens: they share the client's execution threads. */
    private static final int WORKERS = 11;

    private Logger logger = LoggerFactory.getLogger(this.getClass());

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private TransferService transfers;

    private final int workerMaxJobs;

    public static final String TRANSFER_FAILED = "transferFailed";
    public static final String TRANSFER_STATE = "transferState";

    private final IdInterceptor idempotency;

    public ZeebeWorkers(ZeebeProperties zeebeProperties, IdInterceptor idempotency) {
        Integer maxJobs = zeebeProperties.client().evenlyAllocatedMaxJobs();
        // a job's time starts when it is fetched, so no more jobs are fetched than there are threads
        this.workerMaxJobs = maxJobs != null ? maxJobs : Math.max(zeebeProperties.client().maxExecutionThreads() / WORKERS, 1);
        this.idempotency = idempotency;
    }

    @PostConstruct
    public void setupWorkers() {
        open("send-error-to-channel", this::errorSeen);
        open("send-success-to-channel", variables -> Map.of());
        open("notify-operator", variables -> Map.of());
        open("notify-ams-failure", variables -> Map.of());
        open("send-unknown-to-channel", this::operatorNeeded);
        // the two send each other's message; no workflow in Gazelle uses them
        open("send-payee-success-to-channel", variables -> sendTransferResponse("send-payee-success-to-channel", variables,
                Map.of(ERROR_INFORMATION, "Custom Error: Failed to deposit!", TRANSFER_FAILED, true)));
        open("send-payee-failure-to-channel", variables -> sendTransferResponse("send-payee-failure-to-channel", variables,
                Map.of(TRANSFER_STATE, "COMMITTED", TRANSFER_FAILED, false)));
        open("invoke-ack-workers", variables -> Map.of());
        open("zeebe-consistency-worker", variables -> Map.of());
        open("validate-transactional-data", this::validate);
        callTransferRoute();
    }

    /** No step here has a failure branch: after three tries the job stops for a person. */
    private void open(String jobType, Step step) {
        StepHandler handler = StepHandler.step(step, null);
        zeebeClient.newWorker().jobType(jobType).handler((client, job) -> {
            logger.info("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
            handler.handle(client, job);
        }).name(jobType).maxJobsActive(workerMaxJobs).open();
    }

    private Map<String, Object> errorSeen(Map<String, Object> variables) {
        Object errorInfoVariable = variables.get(ERROR_INFORMATION);
        if (errorInfoVariable != null) {
            logger.error("Transfer {} ended with an error, code {}", variables.get(TRANSACTION_ID), errorCode(errorInfoVariable));
            // the other side's text, which can name a customer
            logger.debug("Error occurred: {}", describeErrorInformation(errorInfoVariable));
        }
        return Map.of(TRANSFER_CREATE_FAILED, false);
    }

    private Map<String, Object> operatorNeeded(Map<String, Object> variables) {
        logger.info("Transfer {} response did not arrive, operator decision required!", variables.get(TRANSACTION_ID));
        return Map.of();
    }

    /** The code of a Mojaloop error document. Unlike the rest of it, it names no customer. */
    private static String errorCode(Object errorInfoVariable) {
        try {
            return new JSONObject(String.valueOf(errorInfoVariable)).getJSONObject("errorInformation").optString("errorCode", "none");
        } catch (JSONException e) {
            return "none";
        }
    }

    /**
     * Describes the errorInformation variable for logging. Connectors set it either to a Mojaloop error document
     * ({"errorInformation":{"errorCode":..,"errorDescription":..}}) or to plain text, e.g. ams-mifosx on a Fineract
     * failure. Anything that is not the Mojaloop form is returned as-is, so logging the error can never fail the job.
     */
    static String describeErrorInformation(Object errorInfoVariable) {
        String raw = String.valueOf(errorInfoVariable);
        try {
            JSONObject errorInformation = new JSONObject(raw).getJSONObject("errorInformation");
            String errorCode = errorInformation.optString("errorCode");
            String errorDescription = errorInformation.optString("errorDescription");
            String errorType;
            try {
                errorType = fromCode(Integer.parseInt(errorCode)).name();
            } catch (RuntimeException e) {
                errorType = "UNKNOWN";
            }
            return String.format("code: %s type: %s message: %s", errorCode, errorType, errorDescription);
        } catch (JSONException e) {
            return raw;
        }
    }

    private void callTransferRoute() {
        zeebeClient.newWorker().jobType(VoucherTransferJob.JOB_TYPE).handler(new VoucherTransferJob(transfers, objectMapper, idempotency))
                .name(VoucherTransferJob.JOB_TYPE).maxJobsActive(workerMaxJobs).open();
    }

    private Map<String, Object> sendTransferResponse(String jobType, Map<String, Object> variables, Map<String, Object> response) {
        variables.putAll(response);
        String transactionId = JobVariables.requiredAsText(variables, TRANSACTION_ID);
        try {
            zeebeClient.newPublishMessageCommand().messageName("transferResponse").correlationKey(transactionId)
                    .messageId(transactionId + "-" + jobType).timeToLive(Duration.ofMillis(30000)).variables(variables).send().join();
        } catch (ClientStatusException refused) {
            // ALREADY_EXISTS: an earlier try of this job sent it
            if (refused.getStatusCode() != Status.Code.ALREADY_EXISTS) {
                throw refused;
            }
        }
        return Map.of();
    }

    private Map<String, Object> validate(Map<String, Object> variables) throws JsonProcessingException {
        TransactionChannelRequestDTO channelRequestDTO = new ObjectMapper().readValue(variables.get(CHANNEL_REQUEST).toString(),
                TransactionChannelRequestDTO.class);
        if (validateTxn(channelRequestDTO)) {
            return Map.of(TRANSACTION_VALID, true);
        }
        return Map.of(TRANSACTION_VALID, false, ERROR_INFORMATION, "Custom Error: Transaction Invalid", ERROR_DESCRIPTION,
                "Transaction data was wrong or incomplete");
    }

    private boolean validateTxn(TransactionChannelRequestDTO channelRequestDTO) {
        boolean valid = false;
        String payerIdentifierType = channelRequestDTO.getPayer().getPartyIdInfo().getPartyIdType().toString();
        String payeeIdentifierType = channelRequestDTO.getPayee().getPartyIdInfo().getPartyIdType().toString();
        if (payerIdentifierType.equalsIgnoreCase("MSISDN") || payerIdentifierType.equalsIgnoreCase("ACCOUNTID")) {
            String payerIdentity = channelRequestDTO.getPayer().getPartyIdInfo().getPartyIdentifier();
            valid = payerIdentity.matches("^[\\d*#+]+$");
            if (payeeIdentifierType.equalsIgnoreCase("MSISDN") || payeeIdentifierType.equalsIgnoreCase("ACCOUNTID")) {
                String payeeIdentity = channelRequestDTO.getPayee().getPartyIdInfo().getPartyIdentifier();
                valid = payeeIdentity.matches("^[\\d*#+]+$");
            }
        }
        if (channelRequestDTO.getNote() != null && channelRequestDTO.getNote().contains("Duplicate Transaction")) {
            valid = !channelRequestDTO.getNote().contains("Duplicate transaction");
        }

        return valid;
    }
}
