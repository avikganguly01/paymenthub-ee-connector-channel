package org.mifos.connector.channel.gsma_api;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import org.mifos.connector.channel.api.implementation.RouteResults;
import org.mifos.connector.channel.service.GsmaPaymentService;
import org.mifos.connector.common.gsma.dto.GSMATransaction;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class GSMADepositAPIController implements GSMADepositAPI {

    @Autowired
    private GsmaPaymentService payments;

    @Override
    public RequestStateDTO gsmadeposit(String tenant, String correlationId, GSMATransaction requestBody) throws JsonProcessingException {
        try {
            return payments.startDeposit(tenant, correlationId, requestBody);
        } catch (ClientStatusException zeebe) {
            // NOT_FOUND keeps its answer, GlobalExceptionMapper's 412
            throw zeebe.getStatusCode() == Status.Code.NOT_FOUND ? zeebe : RouteResults.zeebeFailure(zeebe);
        }
    }
}
