package org.mifos.connector.channel.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.mifos.connector.channel.model.ValidationRequestDTO;
import org.mifos.connector.channel.model.ValidationResponseDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/** Asks a biller's AMS connector whether an account can be paid. */
@Service
public class BillerValidationService {

    private static final Logger LOGGER = LoggerFactory.getLogger(BillerValidationService.class);

    private final RestClient http;
    private final ObjectMapper objectMapper;

    public BillerValidationService(RestClient http, ObjectMapper objectMapper) {
        this.http = http;
        this.objectMapper = objectMapper;
    }

    /** The biller's answer. A biller that fails or can't be reached is answered as not reconciled. */
    public ValidationResponseDTO validate(String amsUrl, String amsName, String accountHoldingInstitutionId, ValidationRequestDTO request) {
        try {
            byte[] body = objectMapper.writeValueAsBytes(request);
            // written as a stream, so that no Content-Type is added: the billers never got one
            byte[] answer = http.post().uri(amsUrl + "/api/v1/paybill/validate/" + amsName)
                    .header("accountHoldingInstitutionId", accountHoldingInstitutionId).accept(MediaType.ALL).contentLength(body.length)
                    .body(out -> out.write(body)).retrieve().body(byte[].class);
            return objectMapper.readValue(answer, ValidationResponseDTO.class);
        } catch (Exception e) {
            // only these messages are known to hold no body
            LOGGER.warn("Validation by {} failed: {}", amsName,
                    e instanceof RestClientException ? e.getMessage() : e.getClass().getSimpleName());
            return new ValidationResponseDTO();
        }
    }
}
