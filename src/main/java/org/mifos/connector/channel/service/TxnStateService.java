package org.mifos.connector.channel.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import javax.net.ssl.HttpsURLConnection;
import org.json.JSONObject;
import org.mifos.connector.channel.camel.config.Client;
import org.mifos.connector.channel.camel.config.ClientProperties;
import org.mifos.connector.channel.config.OperationsProperties;
import org.mifos.connector.channel.config.RestAuthorizationProperties;
import org.mifos.connector.channel.model.OpsTxnResponseDTO;
import org.mifos.connector.channel.model.TxnStateResponseDTO;
import org.mifos.connector.channel.utils.Constants;
import org.mifos.connector.common.mojaloop.type.TransferState;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;
import org.springframework.web.util.UriComponentsBuilder;

/** The state of a transfer or transaction request by the caller's correlation ID. */
@Service
public class TxnStateService {

    private final TenantFlows tenants;
    private final ClientProperties clients;
    private final OperationsProperties operations;
    private final RestAuthorizationProperties authorization;
    private final RestClient http;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public TxnStateService(TenantFlows tenants, ClientProperties clients, OperationsProperties operations,
            RestAuthorizationProperties authorization, RestClient http) {
        this.tenants = tenants;
        this.clients = clients;
        this.operations = operations;
        this.authorization = authorization;
        this.http = http;
    }

    public TxnStateResponseDTO getTxnState(String tenant, String correlationId, String requestType) throws JsonProcessingException {
        tenants.requireKnown(tenant);
        // fails for a tenant without a client, also when no token is asked for
        Client client = clients.getClient(tenant);
        if (operations.authEnabled()) {
            requireToken(tenant, client);
        }

        boolean transfers = requestType.isEmpty() || requestType.equalsIgnoreCase("transfers");
        String path = transfers ? operations.endpoint().transfers() : operations.endpoint().transactionReq();
        String found = get(path + Constants.CLIENT_CORRELATION_ID + Constants.EQUALS_SIGN + correlationId, tenant);
        OpsTxnResponseDTO transaction = objectMapper.treeToValue(objectMapper.readTree(found).get(Constants.CONTENT).get(0),
                OpsTxnResponseDTO.class);
        if (transaction == null) {
            return new TxnStateResponseDTO(null, String.valueOf(TransferState.RECEIVED));
        }
        TransferState state = Constants.COMPLETED.equals(String.valueOf(transaction.getStatus())) ? TransferState.COMMITTED
                : TransferState.RECEIVED;
        long workflowInstanceKey = transaction.getWorkflowInstanceKey();
        // nothing in the answer comes from the details, but details without a readable transferCode still fail the
        // lookup
        JSONObject details = new JSONObject(get("/transfer/" + workflowInstanceKey, tenant));
        TransferStatusService.value(details.getJSONArray(Constants.VARIABLES), Constants.TRANSFER_CODE);
        return new TxnStateResponseDTO(transaction.getTransactionId(), String.valueOf(state));
    }

    private String get(String path, String tenant) {
        return http.get().uri(operations.url() + path).header("Platform-TenantId", tenant).header("Authorization", authorization.header())
                .retrieve().body(String.class);
    }

    // the token is required and then not used: ops-app is sent the configured header
    private void requireToken(String tenant, Client client) {
        // for the whole process, and without effect on the token call below, whose client checks host names. Task 7
        // removes it.
        HttpsURLConnection.setDefaultHostnameVerifier((host, session) -> true);
        String url = UriComponentsBuilder.fromUriString(authorization.host() + "/oauth/token").queryParam("username", client.getClientId())
                .queryParam("password", client.getClientSecret()).queryParam("grant_type", "password").toUriString();
        // toUriString() encodes and uri(String) encodes again, as before
        String answer = http.post().uri(url).header("Platform-TenantId", tenant).header("Authorization", authorization.header()).retrieve()
                .body(String.class);
        new JSONObject(answer).getString(Constants.ACCESS_TOKEN);
    }
}
