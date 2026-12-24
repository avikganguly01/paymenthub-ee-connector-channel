package org.mifos.connector.channel.api.implementation;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.mifos.connector.channel.api.definition.CollectionApi;
import org.mifos.connector.channel.gsma_api.GsmaP2PResponseDto;
import org.mifos.connector.channel.model.CollectionRequestDTO;
import org.mifos.connector.channel.service.CollectionService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class CollectionApiController implements CollectionApi {

    @Autowired
    private CollectionService collections;

    @Autowired
    private ObjectMapper objectMapper;

    @Override
    public GsmaP2PResponseDto collection(String tenant, String correlationId, String paymentScheme, CollectionRequestDTO requestBody)
            throws JsonProcessingException {
        String body = objectMapper.writeValueAsString(requestBody);
        return RouteResults.started(() -> collections.start(tenant, correlationId, paymentScheme, body));
    }

}
