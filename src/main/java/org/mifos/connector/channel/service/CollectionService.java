package org.mifos.connector.channel.service;

import static org.mifos.connector.channel.zeebe.ZeebeVariables.AMS;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.PAYMENT_SCHEME;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.TENANT_ID;

import java.util.HashMap;
import java.util.Map;
import org.json.JSONArray;
import org.json.JSONObject;
import org.mifos.connector.channel.config.BpmnFlowProperties;
import org.mifos.connector.channel.config.MpesaNotificationProperties;
import org.mifos.connector.channel.utils.AMSProps;
import org.mifos.connector.channel.utils.AMSUtils;
import org.mifos.connector.channel.zeebe.ZeebeProcessStarter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/** Starts a collection ({@code /channel/collection}): the workflow of the payer's payment scheme and biller. */
@Service
public class CollectionService {

    private static final String DEFAULT_PAYMENT_SCHEME = "mpesa";

    private final TenantFlows tenants;
    private final BpmnFlowProperties bpmnFlows;
    private final MpesaNotificationProperties mpesaNotification;
    private final String timer;
    private final AMSUtils amsUtils;
    private final ZeebeProcessStarter zeebeProcessStarter;

    public CollectionService(TenantFlows tenants, BpmnFlowProperties bpmnFlows, MpesaNotificationProperties mpesaNotification,
            @Value("${timer}") String timer, AMSUtils amsUtils, ZeebeProcessStarter zeebeProcessStarter) {
        this.tenants = tenants;
        this.bpmnFlows = bpmnFlows;
        this.mpesaNotification = mpesaNotification;
        this.timer = timer;
        this.amsUtils = amsUtils;
        this.zeebeProcessStarter = zeebeProcessStarter;
    }

    /** Starts the collection's workflow and returns its transaction ID. The body is the request as JSON. */
    public String start(String tenant, String correlationId, String paymentScheme, String body) {
        Map<String, Object> extraVariables = new HashMap<>();
        extraVariables.put("initiator", "PAYEE");
        extraVariables.put("initiatorType", "BUSINESS");
        extraVariables.put("scenario", "MPESA");

        tenants.requireKnown(tenant);
        extraVariables.put(TENANT_ID, tenant);
        String scheme = paymentScheme == null || paymentScheme.isBlank() ? DEFAULT_PAYMENT_SCHEME : paymentScheme.toLowerCase();
        extraVariables.put(PAYMENT_SCHEME, scheme);

        JSONObject request = new JSONObject(body);
        Biller biller = biller(request.getJSONArray("payer"));
        String currency = request.getJSONObject("amount").getString("currency");
        String customData = String.valueOf(amsUtils.getOrDefault(request, "customData", ""));
        extraVariables.put(AMS, biller.ams());
        extraVariables.put("accountId", biller.accountId());
        extraVariables.put("phoneNumber", biller.phoneNumber());

        String bpmn = tenants.flow(tenant, "outbound-transfer-request").orElse(bpmnFlows.inboundTransactionReqFlow())
                .replace("{dfspid}", tenant).replace("{ams}", biller.ams()).replace("{ps}", scheme);

        extraVariables.put("customData", customData);
        extraVariables.put("currency", currency);
        extraVariables.put("amount", request.getJSONObject("amount").getString("amount"));
        extraVariables.put("isNotificationsSuccessEnabled", mpesaNotification.success().enabled());
        extraVariables.put("isNotificationsFailureEnabled", mpesaNotification.failure().enabled());
        extraVariables.put("timer", timer);
        extraVariables.put("clientCorrelationId", correlationId);

        return zeebeProcessStarter.startInboundTransactionZeebeWorkflow(bpmn, body, extraVariables);
    }

    /** The first biller in {@code ams.groups} that fits one of the payer's two identifiers. */
    private Biller biller(JSONArray payer) {
        String primaryName = ((JSONObject) payer.get(0)).getString("key");
        String secondaryName = ((JSONObject) payer.get(1)).getString("key");
        String primaryValue = ((JSONObject) payer.get(0)).getString("value");
        String secondaryValue = ((JSONObject) payer.get(1)).getString("value");
        String ams = "value";
        for (AMSProps.AMS group : amsUtils.postConstruct()) {
            String identifier = group.getIdentifier();
            if (identifier.equalsIgnoreCase(secondaryName)) {
                return new Biller(group.getValue(), secondaryValue, primaryValue);
            } else if (identifier.equalsIgnoreCase(primaryName)) {
                return new Biller(group.getValue(), primaryValue, secondaryValue);
            } else if (identifier.equalsIgnoreCase("default")) {
                ams = group.getDefaultValue();
            }
        }
        // no fit: the second identifier is taken as the account, whatever it is called
        return new Biller(ams, secondaryValue, primaryValue);
    }

    private record Biller(String ams, String accountId, String phoneNumber) {
    }
}
