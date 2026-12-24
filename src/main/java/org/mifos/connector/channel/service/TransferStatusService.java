package org.mifos.connector.channel.service;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.json.JSONArray;
import org.json.JSONObject;
import org.mifos.connector.channel.camel.config.Client;
import org.mifos.connector.channel.camel.config.ClientProperties;
import org.mifos.connector.channel.config.OperationsProperties;
import org.mifos.connector.channel.config.RestAuthorizationProperties;
import org.mifos.connector.common.channel.dto.TransactionStatusResponseDTO;
import org.mifos.connector.common.mojaloop.type.TransferState;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

/** The state of a transfer as ops-app knows it: {@code GET /channel/transfer/{transactionId}}. */
@Service
public class TransferStatusService {

    private final TenantFlows tenants;
    private final ClientProperties clients;
    private final String authHost;
    private final String operationsUrl;
    private final RestClient http;

    public TransferStatusService(TenantFlows tenants, ClientProperties clients, RestAuthorizationProperties authorization,
            OperationsProperties operations, RestClient http) {
        this.tenants = tenants;
        this.clients = clients;
        this.authHost = authorization.host();
        this.operationsUrl = operations.url();
        this.http = http;
    }

    /** Asks ops-app with a token of the tenant's client. No time of completion: the API never answered one. */
    public TransactionStatusResponseDTO byTransactionId(String tenant, String transactionId) {
        tenants.requireKnown(tenant);
        Client client = clients.getClient(tenant);
        String basic = Base64.getEncoder()
                .encodeToString((client.getClientId() + ":" + client.getClientSecret()).getBytes(StandardCharsets.UTF_8));
        String token = new JSONObject(http.post().uri(authHost + "/oauth/token?grant_type=client_credentials")
                .header("Platform-TenantId", tenant).header("Authorization", "Basic " + basic).retrieve().body(String.class))
                .getString("access_token");
        JSONArray transfers = get("/transfers?page=0&size=20&transactionId=" + transactionId, tenant, token).getJSONArray("content");

        TransactionStatusResponseDTO response = new TransactionStatusResponseDTO();
        response.setTransactionId(transactionId);
        response.setTransferState(TransferState.RECEIVED);
        response.setClientRefId("000000");
        if (transfers.length() != 1) {
            return response;
        }
        JSONObject transfer = transfers.getJSONObject(0);
        long workflowInstanceKey = transfer.getLong("workflowInstanceKey");
        if ("COMPLETED".equals(transfer.getString("status"))) {
            response.setTransferState(TransferState.COMMITTED);
        }
        JSONArray variables = get("/transfer/" + workflowInstanceKey, tenant, token).getJSONArray("variables");
        String transferCode = value(variables, "transferCode");
        response.setTransferId(transferCode == null ? null : transferCode.replace("\"", ""));
        String channelRequest = value(variables, "channelRequest");
        if (channelRequest != null) {
            // a JSON text that holds JSON
            String json = channelRequest.substring(1, channelRequest.length() - 1).replace("\\\"", "\"");
            response.setClientRefId(new JSONObject(json).optString("clientRefId", "000000"));
        }
        return response;
    }

    private JSONObject get(String path, String tenant, String token) {
        return new JSONObject(http.get().uri(operationsUrl + path).header("Platform-TenantId", tenant)
                .header("Authorization", "Bearer " + token).retrieve().body(String.class));
    }

    private static String value(JSONArray variables, String name) {
        for (Object each : variables) {
            JSONObject variable = (JSONObject) each;
            if (name.equals(variable.getString("name"))) {
                return variable.getString("value");
            }
        }
        return null;
    }
}
