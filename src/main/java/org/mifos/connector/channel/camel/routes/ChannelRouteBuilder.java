package org.mifos.connector.channel.camel.routes;

import static java.util.Base64.getEncoder;
import static java.util.Spliterators.spliteratorUnknownSize;
import static java.util.stream.StreamSupport.stream;
import static org.mifos.connector.channel.camel.config.CamelProperties.BATCH_ID;
import static org.mifos.connector.channel.camel.config.CamelProperties.CLIENTCORRELATIONID;
import static org.mifos.connector.channel.zeebe.ZeebeMessages.OPERATOR_MANUAL_RECOVERY;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.TENANT_ID;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.TRANSACTION_ID;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;
import io.camunda.zeebe.client.ZeebeClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Spliterator;
import javax.net.ssl.HttpsURLConnection;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.model.dataformat.JsonLibrary;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;
import org.mifos.connector.channel.camel.UnknownTenantException;
import org.mifos.connector.channel.camel.config.Client;
import org.mifos.connector.channel.camel.config.ClientProperties;
import org.mifos.connector.channel.config.BpmnFlowProperties;
import org.mifos.connector.channel.config.OperationsProperties;
import org.mifos.connector.channel.config.RestAuthorizationProperties;
import org.mifos.connector.channel.model.OpsTxnResponseDTO;
import org.mifos.connector.channel.model.ValidationResponseDTO;
import org.mifos.connector.channel.utils.Constants;
import org.mifos.connector.channel.zeebe.ZeebeProcessStarter;
import org.mifos.connector.common.camel.AuthProcessor;
import org.mifos.connector.common.camel.AuthProperties;
import org.mifos.connector.common.camel.ErrorHandlerRouteBuilder;
import org.mifos.connector.common.channel.dto.TransactionStatusResponseDTO;
import org.mifos.connector.common.mojaloop.type.TransferState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.util.UriComponentsBuilder;

@Component
public class ChannelRouteBuilder extends ErrorHandlerRouteBuilder {

    private Logger logger = LoggerFactory.getLogger(this.getClass());

    private String inboundTransactionReqFlow;
    private String restAuthHost;
    private String operationsUrl;
    private Boolean operationsAuthEnabled;
    private String transfersEndpoint;
    private String transactionEndpoint;
    private ZeebeProcessStarter zeebeProcessStarter;
    private ZeebeClient zeebeClient;
    private List<String> dfspIds;
    private ObjectMapper objectMapper;
    private ClientProperties clientProperties;
    private RestTemplate restTemplate;
    private String restAuthHeader;

    public ChannelRouteBuilder(@Value("#{'${dfspids}'.split(',')}") List<String> dfspIds, BpmnFlowProperties bpmnFlows,
            OperationsProperties operations, RestAuthorizationProperties restAuthorization, ZeebeClient zeebeClient,
            ZeebeProcessStarter zeebeProcessStarter, @Autowired(required = false) AuthProcessor authProcessor,
            @Autowired(required = false) AuthProperties authProperties, ObjectMapper objectMapper, ClientProperties clientProperties,
            RestTemplate restTemplate) {
        super(authProcessor, authProperties);
        super.configure();
        this.inboundTransactionReqFlow = bpmnFlows.inboundTransactionReqFlow();
        this.zeebeProcessStarter = zeebeProcessStarter;
        this.zeebeClient = zeebeClient;
        this.dfspIds = dfspIds;
        this.objectMapper = objectMapper;
        this.clientProperties = clientProperties;
        this.restTemplate = restTemplate;
        this.restAuthHost = restAuthorization.host();
        this.operationsUrl = operations.url();
        this.transfersEndpoint = operations.endpoint().transfers();
        this.transactionEndpoint = operations.endpoint().transactionReq();
        this.restAuthHeader = restAuthorization.header();
        this.operationsAuthEnabled = operations.authEnabled();
    }

    @Override
    public void configure() {
        handleExceptions();
        indexRoutes();
        transferRoutes();
        transactionRoutes();
        jobRoutes();
        workflowRoutes();
        acknowledgementRoutes();
        inboundTransferC2bImplementationRoutes();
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

    private void indexRoutes() {
        from("direct:get-index").setHeader(Exchange.HTTP_RESPONSE_CODE, constant(200)).setBody(constant(""));
    }

    private void transferRoutes() {
        from("direct:get-transfer-transaction-id").id("transfer-details")
                .log(LoggingLevel.INFO, "## CHANNEL -> inbound transferDetail request for ${header.transactionId}").process(e -> {
                    String tenantId = e.getIn().getHeader("Platform-TenantId", String.class);
                    if (tenantId == null || !dfspIds.contains(tenantId)) {
                        throw new UnknownTenantException(tenantId);
                    }
                    Client client = clientProperties.getClient(tenantId);
                    HttpHeaders httpHeaders = new HttpHeaders();
                    httpHeaders.add("Platform-TenantId", tenantId);
                    httpHeaders.add("Authorization", "Basic " + getEncoder()
                            .encodeToString((client.getClientId() + ":" + client.getClientSecret()).getBytes(StandardCharsets.UTF_8)));

                    HttpEntity<String> entity = new HttpEntity<>(null, httpHeaders);
                    ResponseEntity<String> exchange = restTemplate.exchange(restAuthHost + "/oauth/token?grant_type=client_credentials",
                            HttpMethod.POST, entity, String.class);
                    String token = new JSONObject(exchange.getBody()).getString("access_token");

                    String transactionId = e.getIn().getHeader("transactionId", String.class);

                    httpHeaders.remove("Authorization");
                    httpHeaders.add("Authorization", "Bearer " + token);
                    entity = new HttpEntity<>(null, httpHeaders);
                    exchange = restTemplate.exchange(operationsUrl + "/transfers?page=0&size=20&transactionId=" + transactionId,
                            HttpMethod.GET, entity, String.class);
                    JSONArray contents = new JSONObject(exchange.getBody()).getJSONArray("content");

                    TransactionStatusResponseDTO response = new TransactionStatusResponseDTO();
                    if (contents.length() != 1) {
                        response.setClientRefId("000000");
                        response.setCompletedTimestamp(null);
                        response.setTransactionId(transactionId);
                        response.setTransferState(TransferState.RECEIVED);
                        response.setTransferId(null);
                    } else {
                        JSONObject transfer = contents.getJSONObject(0);
                        long workflowInstanceKey = transfer.getLong("workflowInstanceKey");
                        String status = transfer.getString("status");
                        response.setCompletedTimestamp(transfer.isNull("completedAt") ? null
                                : LocalDateTime.ofInstant(Instant.ofEpochMilli(transfer.getLong("completedAt")), ZoneId.systemDefault()));
                        response.setTransactionId(transactionId);
                        response.setTransferState("COMPLETED".equals(status) ? TransferState.COMMITTED : TransferState.RECEIVED);

                        exchange = restTemplate.exchange(operationsUrl + "/transfer/" + workflowInstanceKey, HttpMethod.GET, entity,
                                String.class);
                        JSONArray variables = new JSONObject(exchange.getBody()).getJSONArray("variables");
                        String transferCode = getVariableValue(variables.iterator(), "transferCode");
                        response.setTransferId(transferCode == null ? null : transferCode.replace("\"", ""));

                        String channelRequest = getVariableValue(variables.iterator(), "channelRequest");
                        if (channelRequest != null) {
                            JSONObject channelRequestJson = new JSONObject(
                                    channelRequest.substring(1, channelRequest.length() - 1).replace("\\\"", "\""));
                            String clientRefId = channelRequestJson.optString("clientRefId", null);
                            response.setClientRefId(clientRefId == null ? "000000" : clientRefId);
                        } else {
                            response.setClientRefId("000000");
                        }
                    }

                    e.getIn().setBody(objectMapper.writeValueAsString(response));
                });

        // fetch transfer details based on client correlation id
        from("direct:get-txnState-correlationId").id("transfer-details-correlationId")
                .log(LoggingLevel.INFO, "## CHANNEL -> request for txn with client correlation Id" + " ${header.X-CorrelationID}")
                .process(e -> {
                    String tenantId = e.getIn().getHeader("Platform-TenantId", String.class);
                    if (tenantId == null || !dfspIds.contains(tenantId)) {
                        throw new UnknownTenantException(tenantId);
                    }
                    Client client = clientProperties.getClient(tenantId);
                    String requestType = getRequestType(e.getIn().getHeader("requestType", String.class));
                    HttpEntity<String> entity = buildHeader(tenantId, null);
                    if (operationsAuthEnabled) {
                        UriComponentsBuilder builder = buildParams(client);
                        ResponseEntity<String> exchange = callAuthApi(builder, entity);
                        JSONObject jsonObject = new JSONObject(exchange.getBody());
                        String token = jsonObject.getString("access_token");
                        entity = buildHeader(tenantId, token);
                    } else {
                        entity = buildHeader(tenantId, null);
                    }
                    String correlationId = e.getIn().getHeader(CLIENTCORRELATIONID, String.class);
                    ResponseEntity<String> exchange = callOpsTxnApi(requestType, correlationId, entity);
                    JSONArray contents = new JSONObject(exchange.getBody()).getJSONArray("content");
                    TransactionStatusResponseDTO response = new TransactionStatusResponseDTO();
                    if (contents.length() != 1) {
                        response = setTxnNotFound(response, correlationId);
                    } else {
                        JSONObject transfer = contents.getJSONObject(0);
                        response = setTxnFound(response, transfer);
                        exchange = fetchApibyWorkflowKey(entity, transfer.getLong("workflowInstanceKey"));
                        JSONArray variables = new JSONObject(exchange.getBody()).getJSONArray("variables");
                        String transferCode = getVariableValue(variables.iterator(), "transferCode");
                        response.setTransferId(transferCode == null ? null : transferCode.replace("\"", ""));
                        response.setClientRefId(correlationId);
                    }
                    e.getIn().setBody(objectMapper.writeValueAsString(response));
                });
    }

    public ResponseEntity<String> fetchApibyWorkflowKey(HttpEntity<String> entity, long workflowInstanceKey) {
        return restTemplate.exchange(operationsUrl + "/transfer/" + workflowInstanceKey, HttpMethod.GET, entity, String.class);
    }

    public ResponseEntity<String> callOpsTxnApi(String requestType, String correlationId, HttpEntity<String> entity) {
        String url = String.format("%s%s%s%s%s", operationsUrl, requestType, Constants.CLIENT_CORRELATION_ID, Constants.EQUALS_SIGN,
                correlationId);
        return restTemplate.exchange(url, HttpMethod.GET, entity, String.class);
    }

    public ResponseEntity<String> callOpsTxnApiUsingWebClient(String requestType, String correlationId, HttpEntity<String> entity) {
        String url = String.format("%s%s%s%s%s", operationsUrl, requestType, Constants.CLIENT_CORRELATION_ID, Constants.EQUALS_SIGN,
                correlationId);

        WebClient webClient = WebClient.create();

        ResponseEntity<String> responseEntity = webClient.method(HttpMethod.GET).uri(url)
                .headers(headers -> headers.putAll(entity.getHeaders())).retrieve().toEntity(String.class).block();

        return responseEntity;
    }

    public ResponseEntity<String> callAuthApi(UriComponentsBuilder builder, HttpEntity<String> entity) {
        return restTemplate.exchange(builder.toUriString(), HttpMethod.POST, entity, String.class);
    }

    public String getRequestType(String requestType) {
        requestType = requestType.isEmpty() ? "transfers" : requestType;
        requestType = requestType.equalsIgnoreCase("transfers") ? transfersEndpoint : transactionEndpoint;
        return requestType;
    }

    private void transactionRoutes() {
        from("direct:post-transaction-resolve").id("transaction-resolve").log(LoggingLevel.INFO, "## operator transaction resolve")
                .process(e -> {
                    Map<String, Object> variables = new HashMap<>();
                    JSONObject request = new JSONObject(e.getIn().getBody(String.class));
                    request.keys().forEachRemaining(k -> {
                        variables.put(k, request.get(k));
                    });

                    zeebeClient.newPublishMessageCommand().messageName(OPERATOR_MANUAL_RECOVERY)
                            .correlationKey(e.getIn().getHeader(TRANSACTION_ID, String.class)).timeToLive(Duration.ofMillis(30000))
                            .variables(variables).send();
                }).setBody(constant((Object) null));
    }

    private void jobRoutes() {
        from("direct:post-job-resolve").id("job-resolve").log(LoggingLevel.INFO, "## operator job resolve").process(e -> {
            JSONObject request = new JSONObject(e.getIn().getBody(String.class));
            JSONObject incident = request.getJSONObject("incident");
            Map<String, Object> newVariables = new HashMap<>();
            JSONObject requestedVariables = request.getJSONObject("variables");
            requestedVariables.keys().forEachRemaining(k -> {
                newVariables.put(k, requestedVariables.get(k));
            });

            zeebeClient.newSetVariablesCommand(incident.getLong("elementInstanceKey")).variables(newVariables).send();

            zeebeClient.newUpdateRetriesCommand(incident.getLong("jobKey")).retries(incident.getInt("newRetries")).send();

            zeebeClient.newResolveIncidentCommand(incident.getLong("key")).send();
        }).setBody(constant((Object) null));

    }

    private void workflowRoutes() {
        from("direct:post-workflow-resolve").id("workflow-resolve").log(LoggingLevel.INFO, "## operator workflow resolve").process(e -> {
            JSONObject request = new JSONObject(e.getIn().getBody(String.class));
            JSONObject incident = request.getJSONObject("incident");
            Map<String, Object> newVariables = new HashMap<>();
            JSONObject requestedVariables = request.getJSONObject("variables");
            requestedVariables.keys().forEachRemaining(k -> {
                newVariables.put(k, requestedVariables.get(k));
            });

            zeebeClient.newSetVariablesCommand(incident.getLong("elementInstanceKey")).variables(newVariables).send();

            zeebeClient.newResolveIncidentCommand(incident.getLong("key")).send();
        }).setBody(constant((Object) null));

        from("direct:post-workflow-instanceKey-cancel").id("workflow-cancel")
                .log(LoggingLevel.INFO, "## operator workflow cancel ${header.workflowInstanceKey}").process(e -> zeebeClient
                        .newCancelInstanceCommand(Long.parseLong(e.getIn().getHeader("workflowInstanceKey", String.class))).send())
                .setBody(constant((Object) null));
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

    private void inboundTransferC2bImplementationRoutes() {
        from("direct:post-validation-ams").id("validation-ams").log(LoggingLevel.INFO, "Validation Check").process(e -> {
            String paybillRequestBodyString = e.getIn().getBody(String.class);
            logger.debug("Payload : {}", paybillRequestBodyString);
            JSONObject body = new JSONObject(paybillRequestBodyString);
            String amsURL = e.getIn().getHeader("amsUrl").toString();
            String finalAmsVal = e.getIn().getHeader("amsName").toString();
            String accountHoldingInstitutionId = e.getIn().getHeader("accountHoldingInstitutionId").toString();
            logger.debug("Final Value for ams : " + finalAmsVal);
            logger.debug("AMS URL : {}", amsURL);
            logger.debug("accountHoldingInstitutionId: {}", accountHoldingInstitutionId);
            e.getIn().setBody(body.toString());
            e.setProperty("amsURL", amsURL);
            e.setProperty("finalAmsVal", finalAmsVal);
            e.getIn().removeHeaders("*");
            e.getIn().setHeader("accountHoldingInstitutionId", accountHoldingInstitutionId);
            logger.debug("Header:{}", e.getIn().getHeaders());
        }).log("${header.amsURL},${header.finalAmsVal}")
                .toD("${header.amsURL}" + "/api/v1/paybill/validate/" + "${header.finalAmsVal}" + "?bridgeEndpoint=true")
                .id("ams-validation-response").unmarshal().json(JsonLibrary.Jackson, ValidationResponseDTO.class)
                .log(LoggingLevel.INFO, "## AMS Validation response DTO").setBody(e -> {
                    ValidationResponseDTO validationResponseDTO = e.getIn().getBody(ValidationResponseDTO.class);
                    try {
                        return objectMapper.writeValueAsString(validationResponseDTO);
                    } catch (JsonProcessingException ex) {
                        throw new RuntimeException(ex);
                    }
                });
    }

    public String getVariableValue(Iterator<Object> iterator, String variableName) {
        String value = stream(spliteratorUnknownSize(iterator, Spliterator.ORDERED), false).map(v -> (JSONObject) v)
                .filter(v -> variableName.equals(v.getString("name"))).findFirst().map(v -> v.getString("value")).orElse(null);
        logger.debug("Variable {} found, value: {}", variableName, value);
        return value;
    }

    public TransactionStatusResponseDTO setTxnFound(TransactionStatusResponseDTO response, JSONObject transfer) {
        String status = transfer.has("status") ? transfer.getString("status") : transfer.getString("state");
        response.setCompletedTimestamp(transfer.isNull("completedAt") ? null
                : LocalDateTime.ofInstant(Instant.ofEpochMilli(transfer.getLong("completedAt")), ZoneId.systemDefault()));
        response.setTransactionId(transfer.getString("transactionId"));
        response.setTransferState("COMPLETED".equals(status) ? TransferState.COMMITTED : TransferState.RECEIVED);
        return response;
    }

    public TransactionStatusResponseDTO setTxnNotFound(TransactionStatusResponseDTO response, String correlationId) {
        logger.debug("Transaction not found for correlationId: {}", correlationId);
        response.setClientRefId(correlationId);
        response.setCompletedTimestamp(null);
        response.setTransactionId(null);
        response.setTransferState(TransferState.RECEIVED);
        response.setTransferId(null);
        return response;
    }

    public UriComponentsBuilder buildParams(Client client) {
        HttpsURLConnection.setDefaultHostnameVerifier((restAuthHost, session) -> true);
        UriComponentsBuilder builder = UriComponentsBuilder.fromUriString(restAuthHost + "/oauth/token")
                // Add query parameter
                .queryParam("username", client.getClientId()).queryParam("password", client.getClientSecret())
                .queryParam("grant_type", "password");
        logger.debug("Builder : {}", builder.toUriString());
        return builder;
    }

    public HttpEntity<String> buildHeader(String tenantId, String token) {
        HttpHeaders httpHeaders = new HttpHeaders();
        if (token == null) {
            httpHeaders.add("Platform-TenantId", tenantId);
            httpHeaders.add("Authorization", restAuthHeader);
            logger.debug("Headers {}", httpHeaders.toSingleValueMap());
        } else {
            httpHeaders.add("Platform-TenantId", tenantId);
            httpHeaders.remove("Authorization");
            httpHeaders.add("Authorization", "Bearer " + token);
        }
        HttpEntity<String> entity = new HttpEntity<String>(null, httpHeaders);
        return entity;
    }

    public TransactionStatusResponseDTO setTxnFound(TransactionStatusResponseDTO response, OpsTxnResponseDTO txnResponseDTO) {
        String status = String.valueOf(txnResponseDTO.getStatus());

        response.setCompletedTimestamp(txnResponseDTO.getCompletedAt() == null ? null
                : txnResponseDTO.getCompletedAt().toInstant().atZone(ZoneId.systemDefault()).toLocalDateTime());

        response.setTransactionId(txnResponseDTO.getTransactionId());
        response.setTransferState(Constants.COMPLETED.equals(status) ? TransferState.COMMITTED : TransferState.RECEIVED);
        return response;
    }

}
