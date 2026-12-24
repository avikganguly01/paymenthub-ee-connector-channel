package org.mifos.connector.channel.api.implementation;

import org.mifos.connector.channel.api.definition.ValidationApi;
import org.mifos.connector.channel.model.ValidationRequestDTO;
import org.mifos.connector.channel.model.ValidationResponseDTO;
import org.mifos.connector.channel.service.BillerValidationService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ValidationApiController implements ValidationApi {

    @Autowired
    private BillerValidationService billers;

    @Override
    public ValidationResponseDTO validation(String amsUrl, String amsName, String accountHoldingInstitutionId, String contentTypeVal,
            ValidationRequestDTO validationRequestDTO, String primaryIdentifierName, String primaryIdentifierVal) {
        return billers.validate(amsUrl, amsName, accountHoldingInstitutionId, validationRequestDTO);
    }
}
