package org.mifos.connector.channel.service;

import static org.mifos.connector.channel.zeebe.ZeebeVariables.CHANNEL_REQUEST;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.TENANT_ID;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import org.mifos.connector.channel.utils.AMSUtils;
import org.mifos.connector.channel.zeebe.ZeebeProcessStarter;
import org.mifos.connector.common.gsma.dto.GsmaTransfer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/** Starts a GSMA transaction ({@code /channel/gsma/transaction}). Neither the tenant nor the body is checked. */
@Service
public class GsmaTransactionService {

    private final String timer;
    private final AMSUtils amsUtils;
    private final ObjectMapper objectMapper;
    private final ZeebeProcessStarter zeebeProcessStarter;

    public GsmaTransactionService(@Value("${timer}") String timer, AMSUtils amsUtils, ObjectMapper objectMapper,
            ZeebeProcessStarter zeebeProcessStarter) {
        this.timer = timer;
        this.amsUtils = amsUtils;
        this.objectMapper = objectMapper;
        this.zeebeProcessStarter = zeebeProcessStarter;
    }

    /** Starts the workflow named after the transaction, the AMS and the tenant, and returns its transaction ID. */
    public String start(GsmaTransfer body, String correlationId, String amsName, String accountHoldingInstitutionId, String callbackUrl,
            String tenant) throws JsonProcessingException {
        Map<String, Object> variables = amsUtils.setZeebeVariables(body.getCustomData(), timer);
        String tenantId = tenant == null || tenant.isEmpty() ? accountHoldingInstitutionId : tenant;
        variables.put(TENANT_ID, tenantId);
        variables.put("accountHoldingInstitutionId", accountHoldingInstitutionId);
        variables.put(CHANNEL_REQUEST, objectMapper.writeValueAsString(body));
        variables.put("clientCorrelationId", correlationId);
        variables.put("X-CallbackURL", callbackUrl);
        // tenantId in workflowName should be changed to accountHoldingInstitutionId
        String workflowName = body.getSubType() + "_" + body.getType() + "_" + amsName + "-" + tenantId;
        return zeebeProcessStarter.startZeebeWorkflowC2B(workflowName, variables);
    }
}
