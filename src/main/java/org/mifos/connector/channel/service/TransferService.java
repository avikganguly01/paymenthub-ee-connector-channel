package org.mifos.connector.channel.service;

import static org.mifos.connector.channel.camel.config.CamelProperties.BATCH_ID;
import static org.mifos.connector.channel.camel.config.CamelProperties.REGISTERING_INSTITUTION_ID;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.IS_RTP_REQUEST;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.TENANT_ID;
import static org.mifos.connector.common.mojaloop.type.InitiatorType.CONSUMER;
import static org.mifos.connector.common.mojaloop.type.Scenario.TRANSFER;
import static org.mifos.connector.common.mojaloop.type.TransactionRole.PAYER;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.mifos.connector.channel.config.BpmnFlowProperties;
import org.mifos.connector.channel.config.DestinationProperties;
import org.mifos.connector.channel.zeebe.ZeebeProcessStarter;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.mojaloop.dto.FspMoneyData;
import org.mifos.connector.common.mojaloop.dto.TransactionType;
import org.springframework.stereotype.Service;

/** Starts a transfer from the payer's side: {@code /channel/transfer} and the voucher job. */
@Service
public class TransferService {

    private final TenantFlows tenants;
    private final BpmnFlowProperties bpmnFlows;
    private final String destinationDfspId;
    private final Validator validator;
    private final ObjectMapper objectMapper;
    private final ZeebeProcessStarter zeebeProcessStarter;

    public TransferService(TenantFlows tenants, BpmnFlowProperties bpmnFlows, DestinationProperties destination, Validator validator,
            ObjectMapper objectMapper, ZeebeProcessStarter zeebeProcessStarter) {
        this.tenants = tenants;
        this.bpmnFlows = bpmnFlows;
        this.destinationDfspId = destination.dfspid();
        this.validator = validator;
        this.objectMapper = objectMapper;
        this.zeebeProcessStarter = zeebeProcessStarter;
    }

    /** Starts the payer's workflow and returns its transaction ID. */
    public String start(TransferRequest request) throws JsonProcessingException {
        TransactionChannelRequestDTO channelRequest = request.body();
        Set<ConstraintViolation<TransactionChannelRequestDTO>> violations = validator.validate(channelRequest);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations);
        }

        Map<String, Object> extraVariables = new HashMap<>();
        extraVariables.put(IS_RTP_REQUEST, false);
        extraVariables.put(BATCH_ID, request.batchId());

        String tenantId = request.tenant();
        tenants.requireKnown(tenantId);
        extraVariables.put(TENANT_ID, tenantId);
        extraVariables.put(REGISTERING_INSTITUTION_ID, request.registeringInstitutionId());

        TransactionType transactionType = new TransactionType();
        transactionType.setInitiator(PAYER);
        transactionType.setInitiatorType(CONSUMER);
        transactionType.setScenario(TRANSFER);
        channelRequest.setTransactionType(transactionType);
        channelRequest.getPayer().getPartyIdInfo().setFspId(tenantId);
        String payeeDfspId = request.payeeDfspId();
        channelRequest.getPayee().getPartyIdInfo().setFspId(payeeDfspId == null || payeeDfspId.isBlank() ? destinationDfspId : payeeDfspId);

        extraVariables.put("customData", String.valueOf(channelRequest.getCustomData()));
        extraVariables.put("currency", channelRequest.getAmount().getCurrency());
        extraVariables.put("initiator", transactionType.getInitiator().name());
        extraVariables.put("initiatorType", transactionType.getInitiatorType().name());
        extraVariables.put("scenario", transactionType.getScenario().name());
        extraVariables.put("amount",
                new FspMoneyData(channelRequest.getAmount().getAmountDecimal(), channelRequest.getAmount().getCurrency()));
        extraVariables.put("clientCorrelationId", request.correlationId());
        extraVariables.put("initiatorFspId", channelRequest.getPayer().getPartyIdInfo().getFspId());
        extraVariables.put("destinationFspId", channelRequest.getPayee().getPartyIdInfo().getFspId());

        boolean special = !bpmnFlows.specialPayerPrefix().isBlank()
                && channelRequest.getPayer().getPartyIdInfo().getPartyIdentifier().startsWith(bpmnFlows.specialPayerPrefix());
        extraVariables.put("specialTermination", special);
        String bpmn = tenants.flow(tenantId, "payment-transfer")
                .orElse(special ? bpmnFlows.specialPaymentTransfer() : bpmnFlows.paymentTransfer()).replace("{dfspid}", tenantId);

        return zeebeProcessStarter.startZeebeWorkflow(bpmn, objectMapper.writeValueAsString(channelRequest), extraVariables);
    }

    public record TransferRequest(String tenant, String batchId, String correlationId, String registeringInstitutionId, String payeeDfspId,
            TransactionChannelRequestDTO body) {
    }
}
