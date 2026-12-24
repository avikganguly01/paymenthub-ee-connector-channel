package org.mifos.connector.exceptionmapper;

/**
 * A payment start or a Camel route behind an API endpoint failed: the endpoint answers with this status and body.
 */
public class RouteFailedException extends RuntimeException {

    private final int status;
    private final String body;

    public RouteFailedException(int status, String body) {
        super("route failed with HTTP " + status);
        this.status = status;
        this.body = body;
    }

    public int status() {
        return status;
    }

    public String body() {
        return body;
    }
}
