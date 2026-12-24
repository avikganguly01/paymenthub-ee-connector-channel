package org.mifos.connector.channel.api.implementation;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.mifos.connector.channel.api.definition.TransferApi;
import org.mifos.connector.channel.gsma_api.GsmaP2PResponseDto;
import org.mifos.connector.channel.service.TransferService;
import org.mifos.connector.channel.service.TransferStatusService;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.channel.dto.TransactionStatusResponseDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class TransferApiController implements TransferApi {

    @Autowired
    private TransferStatusService statuses;

    @Autowired
    private TransferService transfers;

    private Logger logger = LoggerFactory.getLogger(this.getClass());

    @Override
    public GsmaP2PResponseDto transfer(String tenant, String batchId, String correlationId, String registeringInstitutionId,
            String payeeDfspId, TransactionChannelRequestDTO requestBody) throws JsonProcessingException {
        logger.info("Client correlation id: " + correlationId);
        logger.info("Batch id: " + batchId);
        return RouteResults.started(() -> transfers.start(
                new TransferService.TransferRequest(tenant, batchId, correlationId, registeringInstitutionId, payeeDfspId, requestBody)));
    }

    @Override
    public TransactionStatusResponseDTO transferId(String transactionId, String tenant) {
        return RouteResults.attempt(() -> statuses.byTransactionId(tenant, transactionId));
    }
}
