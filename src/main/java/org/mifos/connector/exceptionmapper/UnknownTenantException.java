package org.mifos.connector.exceptionmapper;

/**
 * A request named a tenant this connector isn't configured for. A client error: the API answers 400 (PHEE-509; it was a
 * RuntimeException, and some endpoints answered 200 for it).
 */
public class UnknownTenantException extends RuntimeException {

    private final String tenantId;

    public UnknownTenantException(String tenantId) {
        // the message goes back to the caller: it doesn't echo the tenant, so it doesn't confirm which tenants exist
        super("Missing or unknown Platform-TenantId");
        this.tenantId = tenantId;
    }

    /** The tenant the request named, for logs. */
    public String tenantId() {
        return tenantId;
    }
}
