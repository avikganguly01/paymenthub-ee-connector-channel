package org.mifos.connector.channel.api.implementation;

import org.mifos.connector.channel.api.definition.JobApi;
import org.mifos.connector.channel.service.OperatorService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class JobApiController implements JobApi {

    private static final Logger LOGGER = LoggerFactory.getLogger(JobApiController.class);

    @Autowired
    private OperatorService operators;

    @Override
    public void job(String requestBody) {
        operators.resolveJob(requestBody);
        LOGGER.info("The commands to resolve the job were sent; the answer is 500 all the same");
        throw new IllegalStateException("This endpoint always answers 500");
    }
}
