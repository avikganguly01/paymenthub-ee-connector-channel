package org.mifos.connector.channel.service;

import static org.mifos.connector.channel.camel.config.CamelProperties.AUTH_TYPE;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.IS_AUTHORISATION_REQUIRED;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.IS_RTP_REQUEST;
import static org.mifos.connector.common.mojaloop.type.InitiatorType.CONSUMER;
import static org.mifos.connector.common.mojaloop.type.Scenario.TRANSFER;
import static org.mifos.connector.common.mojaloop.type.TransactionRole.PAYEE;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.mifos.connector.channel.config.BpmnFlowProperties;
import org.mifos.connector.channel.zeebe.ZeebeProcessStarter;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.mojaloop.dto.TransactionType;
import org.springframework.stereotype.Service;

/** Starts a payee's request to be paid ({@code /channel/transactionRequest}). */
@Service
public class TransactionRequestService {

    private final TenantFlows tenants;
    private final BpmnFlowProperties bpmnFlows;
    private final Validator validator;
    private final ObjectMapper objectMapper;
    private final ZeebeProcessStarter zeebeProcessStarter;

    public TransactionRequestService(TenantFlows tenants, BpmnFlowProperties bpmnFlows, Validator validator, ObjectMapper objectMapper,
            ZeebeProcessStarter zeebeProcessStarter) {
        this.tenants = tenants;
        this.bpmnFlows = bpmnFlows;
        this.validator = validator;
        this.objectMapper = objectMapper;
        this.zeebeProcessStarter = zeebeProcessStarter;
    }

    /** Starts the payee's workflow and returns its transaction ID. */
    public String start(String tenant, String correlationId, TransactionChannelRequestDTO body) throws JsonProcessingException {
        Set<ConstraintViolation<TransactionChannelRequestDTO>> violations = validator.validate(body);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations);
        }

        Map<String, Object> extraVariables = new HashMap<>();
        TransactionType transactionType = new TransactionType();
        transactionType.setInitiator(PAYEE);
        transactionType.setInitiatorType(CONSUMER);
        transactionType.setScenario(TRANSFER);
        extraVariables.put("initiator", transactionType.getInitiator().name());
        extraVariables.put("initiatorType", transactionType.getInitiatorType().name());
        extraVariables.put("scenario", transactionType.getScenario().name());

        extraVariables.put(IS_RTP_REQUEST, true);
        // variables.put(AUTH_RETRIES_LEFT, 3); // TODO if auth enabled
        extraVariables.put(IS_AUTHORISATION_REQUIRED, false); // TODO how to decide?
        extraVariables.put(AUTH_TYPE, "NONE");

        tenants.requireKnown(tenant);
        extraVariables.put("clientCorrelationId", correlationId);
        String bpmn = bpmnFlows.transactionRequest().replace("{dfspid}", tenant);

        body.setTransactionType(transactionType);
        return zeebeProcessStarter.startZeebeWorkflow(bpmn, objectMapper.writeValueAsString(body), extraVariables);
    }
}
