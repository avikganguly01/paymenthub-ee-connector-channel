package org.mifos.connector.channel.api.implementation;

import org.mifos.connector.channel.api.definition.TransactionApi;
import org.mifos.connector.channel.gsma_api.GsmaP2PResponseDto;
import org.mifos.connector.channel.service.TransactionRequestService;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class TransactionApiController implements TransactionApi {

    private static final Logger LOGGER = LoggerFactory.getLogger(TransactionApiController.class);

    @Autowired
    private TransactionRequestService transactionRequests;

    @Override
    public GsmaP2PResponseDto transaction(String tenant, String correlationId, TransactionChannelRequestDTO requestBody) {
        return RouteResults.started(() -> transactionRequests.start(tenant, correlationId, requestBody));
    }

    // never reached Zeebe; its answer is kept
    @Override
    public void transactionResolve(String requestBody) {
        LOGGER.warn("Nothing was resolved: use POST /channel/transaction/{transactionId}/resolve of zeebe-ops");
        throw new IllegalStateException("This endpoint always answers 500");
    }
}
