package org.mifos.connector.channel.api.implementation;

import org.mifos.connector.channel.api.definition.WorkflowApi;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.RestController;

/** Neither call ever reached Zeebe. Their answers are kept; zeebe-ops has the calls that work. */
@RestController
public class WorkflowApiController implements WorkflowApi {

    private static final Logger LOGGER = LoggerFactory.getLogger(WorkflowApiController.class);

    @Override
    public String workflow(String requestBody) {
        LOGGER.warn("Nothing was resolved: use POST /channel/workflow/resolve of zeebe-ops");
        return null;
    }

    @Override
    public String workflowKey(String workflowInstanceKey) {
        LOGGER.warn("Nothing was cancelled: use POST /channel/workflow/{workflowInstanceKey}/cancel of zeebe-ops");
        return "{\"violations\":[\"invalid request: NumberFormatException\"]}";
    }
}
