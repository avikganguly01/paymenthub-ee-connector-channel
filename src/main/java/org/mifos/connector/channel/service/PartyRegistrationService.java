package org.mifos.connector.channel.service;

import static org.mifos.connector.channel.zeebe.ZeebeVariables.ACCOUNT;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.PARTY_ID;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.PARTY_ID_TYPE;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.TENANT_ID;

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
import org.mifos.connector.common.channel.dto.RegisterAliasRequestDTO;
import org.springframework.stereotype.Service;

/** Starts the registration of a party's account ({@code /channel/partyRegistration}). */
@Service
public class PartyRegistrationService {

    private final TenantFlows tenants;
    private final BpmnFlowProperties bpmnFlows;
    private final Validator validator;
    private final ObjectMapper objectMapper;
    private final ZeebeProcessStarter zeebeProcessStarter;

    public PartyRegistrationService(TenantFlows tenants, BpmnFlowProperties bpmnFlows, Validator validator, ObjectMapper objectMapper,
            ZeebeProcessStarter zeebeProcessStarter) {
        this.tenants = tenants;
        this.bpmnFlows = bpmnFlows;
        this.validator = validator;
        this.objectMapper = objectMapper;
        this.zeebeProcessStarter = zeebeProcessStarter;
    }

    public void start(String tenant, RegisterAliasRequestDTO body) throws JsonProcessingException {
        Set<ConstraintViolation<RegisterAliasRequestDTO>> violations = validator.validate(body);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations);
        }
        tenants.requireKnown(tenant);
        Map<String, Object> variables = new HashMap<>();
        variables.put(TENANT_ID, tenant);
        variables.put(PARTY_ID_TYPE, body.getIdType().name());
        variables.put(PARTY_ID, body.getIdValue());
        variables.put(ACCOUNT, body.getAccountId());
        String bpmn = bpmnFlows.partyRegistration().replace("{dfspid}", tenant);
        zeebeProcessStarter.startZeebeWorkflow(bpmn, objectMapper.writeValueAsString(body), variables);
    }
}
