package org.mifos.connector.channel.camel.routes;

import static org.mifos.connector.channel.camel.config.CamelProperties.BATCH_ID;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.TENANT_ID;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;
import org.mifos.connector.channel.camel.UnknownTenantException;
import org.mifos.connector.channel.config.BpmnFlowProperties;
import org.mifos.connector.channel.zeebe.ZeebeProcessStarter;
import org.mifos.connector.common.camel.AuthProcessor;
import org.mifos.connector.common.camel.AuthProperties;
import org.mifos.connector.common.camel.ErrorHandlerRouteBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class ChannelRouteBuilder extends ErrorHandlerRouteBuilder {

    private String inboundTransactionReqFlow;
    private ZeebeProcessStarter zeebeProcessStarter;
    private List<String> dfspIds;

    public ChannelRouteBuilder(@Value("#{'${dfspids}'.split(',')}") List<String> dfspIds, BpmnFlowProperties bpmnFlows,
            ZeebeProcessStarter zeebeProcessStarter, @Autowired(required = false) AuthProcessor authProcessor,
            @Autowired(required = false) AuthProperties authProperties) {
        super(authProcessor, authProperties);
        super.configure();
        this.inboundTransactionReqFlow = bpmnFlows.inboundTransactionReqFlow();
        this.zeebeProcessStarter = zeebeProcessStarter;
        this.dfspIds = dfspIds;
    }

    @Override
    public void configure() {
        handleExceptions();
        acknowledgementRoutes();
    }

    private void handleExceptions() {
        onException(InvalidFormatException.class).process(e -> {
            JSONArray violations = new JSONArray();
            // the field and the value, not Jackson's message (it names the DTO classes)
            InvalidFormatException invalid = e.getProperty(Exchange.EXCEPTION_CAUGHT, InvalidFormatException.class);
            violations.put(invalid.getPathReference() == null ? "invalid format" : fieldPath(invalid) + " --- invalid format");

            JSONObject response = new JSONObject();
            response.put("violations", violations);
            e.getIn().setBody(response.toString());
            e.removeProperties("*");
        }).setHeader(Exchange.HTTP_RESPONSE_CODE, constant(400)).stop();

        // Input a route can't read (unparseable JSON, a missing field): 400, nothing was done. It was a 500, which
        // callers read as "outcome unknown" (PHEE-509).
        onException(JsonProcessingException.class, NumberFormatException.class, JSONException.class).process(e -> {
            Exception invalid = e.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class);
            JSONObject response = new JSONObject();
            response.put("violations", new JSONArray().put("invalid request: " + invalid.getClass().getSimpleName()));
            e.getIn().setBody(response.toString());
            e.removeProperties("*");
        }).setHeader(Exchange.HTTP_RESPONSE_CODE, constant(400)).stop();
    }

    private static String fieldPath(InvalidFormatException invalid) {
        return invalid.getPath().stream().map(ref -> ref.getFieldName() != null ? ref.getFieldName() : "[" + ref.getIndex() + "]")
                .reduce((a, b) -> a + "." + b).orElse("?");
    }

    private void acknowledgementRoutes() {
        String id = "invoke-ack-workers";
        from("direct:" + id).id(id).log(LoggingLevel.INFO, "## CHANNEL -> Ack transaction request").process(exchange -> {
            // fetch transaction ids and batch id
            Collection<String> transactionIds = exchange.getProperty("successfulTxIds", ArrayList.class);
            String batchId = (String) exchange.getProperty(BATCH_ID);
            for (String transactionId : transactionIds) {
                Map<String, Object> extraVariables = new HashMap<>();

                String tenantId = exchange.getIn().getHeader("Platform-TenantId", String.class);
                if (tenantId == null || !dfspIds.contains(tenantId)) {
                    throw new UnknownTenantException(tenantId);
                }
                extraVariables.put(TENANT_ID, tenantId);

                String tenantSpecificBpmn = inboundTransactionReqFlow.replace("{dfspid}", tenantId);

                String instanceId = zeebeProcessStarter.startZeebeWorkflow(tenantSpecificBpmn, exchange.getIn().getBody(String.class),
                        extraVariables);
                JSONObject response = new JSONObject();
                response.put("instanceId", instanceId);
                response.put("transactionId", transactionId);
                response.put("batchId", batchId);
                exchange.getIn().setBody(response.toString());
            }
        });
    }
}
