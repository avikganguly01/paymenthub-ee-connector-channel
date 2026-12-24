package org.mifos.connector.channel.api.implementation;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.mifos.connector.channel.api.definition.TxnStateApi;
import org.mifos.connector.channel.model.TxnStateResponseDTO;
import org.mifos.connector.channel.service.TxnStateService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class TxnStateApiController implements TxnStateApi {

    @Autowired
    TxnStateService service;

    @Override
    public TxnStateResponseDTO txnState(String tenant, String correlationId, String requestType) throws JsonProcessingException {
        return service.getTxnState(tenant, correlationId, requestType);
    }
}
