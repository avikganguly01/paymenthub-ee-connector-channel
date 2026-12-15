package org.mifos.connector.channel.camel.config;

public final class CamelProperties {

    private CamelProperties() {}

    public static final String AUTH_TYPE = "authType";
    public static final String BATCH_ID = "batchId";
    public static final String PARTY_LOOKUP_FAILED = "partyLookupFailed";
    public static final String CLIENTCORRELATIONID = "X-CorrelationID";
    public static final String BATCH_ID_HEADER = "X-BatchID";
    /**
     * Sent by a paying bank's bulk-processor with each row of a crediting batch handed to it: the programme batch the
     * rows came from (PHEE-486).
     */
    public static final String PROGRAM_BATCH_ID_HEADER = "X-Program-Batch-ID";
    public static final String PLATFORM_TENANT_ID = "Platform-TenantId";
    public static final String PAYMENT_SCHEME_HEADER = "X-Payment-Scheme";
    public static final String REGISTERING_INSTITUTION_ID = "X-Registering-Institution-ID";
    public static final String PARTY_LOOKUP_FSP_ID = "partyLookupFspId";
    public static final String PAYEE_DFSP_ID = "X-PayeeDFSP-ID";

}
