package org.mifos.connector.channel.api.implementation;

import org.mifos.connector.channel.api.definition.IndexApi;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class IndexApiController implements IndexApi {

    @Override
    public String index() {
        return "";
    }
}
