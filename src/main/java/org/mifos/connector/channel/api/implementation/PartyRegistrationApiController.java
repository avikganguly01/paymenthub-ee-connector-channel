package org.mifos.connector.channel.api.implementation;

import org.mifos.connector.channel.api.definition.PartyRegistrationApi;
import org.mifos.connector.channel.service.PartyRegistrationService;
import org.mifos.connector.common.channel.dto.RegisterAliasRequestDTO;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class PartyRegistrationApiController implements PartyRegistrationApi {

    @Autowired
    private PartyRegistrationService partyRegistrations;

    @Override
    public void partyRegistration(String tenant, RegisterAliasRequestDTO requestBody) {
        ApiErrors.attempt(() -> {
            partyRegistrations.start(tenant, requestBody);
            return null;
        });
    }
}
