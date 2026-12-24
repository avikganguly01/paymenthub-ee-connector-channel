package org.mifos.connector.channel.gsma_api;

import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import org.mifos.connector.channel.api.implementation.RouteResults;
import org.mifos.connector.channel.service.GsmaPaymentService;
import org.mifos.connector.common.channel.dto.PhErrorDTO;
import org.mifos.connector.common.gsma.dto.GSMATransaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class GSMATransferAPIController implements GSMATransferAPI {

    private static final Logger LOGGER = LoggerFactory.getLogger(GSMATransferAPIController.class);

    @Autowired
    private GsmaPaymentService payments;

    @Override
    public ResponseEntity<Object> gsmatransfer(String tenant, String correlationId, String batchId, GSMATransaction requestBody) {
        LOGGER.info("Batch id: {}", batchId);
        try {
            PhErrorDTO refusal = payments.check(requestBody);
            if (refusal != null) {
                return new ResponseEntity<>(refusal, HttpStatus.BAD_REQUEST);
            }
            GsmaP2PResponseDto response = new GsmaP2PResponseDto();
            response.transactionId = payments.startTransfer(tenant, correlationId, batchId, requestBody);
            return new ResponseEntity<>(response, HttpStatus.OK);
        } catch (ClientStatusException zeebe) {
            // NOT_FOUND keeps its answer, GlobalExceptionMapper's 412
            throw zeebe.getStatusCode() == Status.Code.NOT_FOUND ? zeebe : RouteResults.zeebeFailure(zeebe);
        } catch (Exception failure) {
            // not the message: it can quote the request
            LOGGER.error("GSMA transfer failed: tenant {}, correlation ID {}, batch {}: {}", tenant, correlationId, batchId,
                    failure.getClass().getSimpleName());
            LOGGER.debug("GSMA transfer failed", failure);
            return new ResponseEntity<>(null, HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }
}
