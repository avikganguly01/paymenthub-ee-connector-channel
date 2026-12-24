package org.mifos.connector.channel.utils;

public interface Constants {

    String ACCESS_TOKEN = "access_token";
    String CONTENT = "content";
    String WORKFLOW_INSTANCE_KEY = "workflowInstanceKey";
    String TRANSFER_CODE = "transferCode";
    String VARIABLES = "variables";
    String CLIENT_CORRELATION_ID = "clientCorrelationId";
    String EQUALS_SIGN = "=";
    String COMPLETED = "COMPLETED";

    String AUTH_TYPE = "authType";
    String BATCH_ID = "batchId";
    String CLIENTCORRELATIONID = "X-CorrelationID";
    String BATCH_ID_HEADER = "X-BatchID";
    /**
     * Sent by a paying bank's bulk-processor with each row of a crediting batch handed to it: the programme batch the
     * rows came from (PHEE-486).
     */
    String PROGRAM_BATCH_ID_HEADER = "X-Program-Batch-ID";
    String PLATFORM_TENANT_ID = "Platform-TenantId";
    String PAYMENT_SCHEME_HEADER = "X-Payment-Scheme";
    String REGISTERING_INSTITUTION_ID = "X-Registering-Institution-ID";
    String PAYEE_DFSP_ID = "X-PayeeDFSP-ID";
}
