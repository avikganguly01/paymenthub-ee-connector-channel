package org.mifos.connector.channel.api.implementation;

import org.mifos.connector.channel.api.definition.GSMATransactionApi;
import org.mifos.connector.channel.gsma_api.GsmaP2PResponseDto;
import org.mifos.connector.channel.service.GsmaTransactionService;
import org.mifos.connector.common.gsma.dto.GsmaTransfer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class GSMATransactionApiController implements GSMATransactionApi {

    @Autowired
    private GsmaTransactionService gsmaTransactions;

    @Override
    public GsmaP2PResponseDto gsmatransaction(GsmaTransfer requestBody, String correlationId, String amsName, String accountHoldId,
            String callbackURL, String tenantId) {
        return RouteResults
                .started(() -> gsmaTransactions.start(requestBody, correlationId, amsName, accountHoldId, callbackURL, tenantId));
    }
}
