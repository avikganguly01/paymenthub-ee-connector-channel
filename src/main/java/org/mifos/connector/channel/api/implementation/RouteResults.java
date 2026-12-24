package org.mifos.connector.channel.api.implementation;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.camunda.zeebe.client.api.command.InternalClientException;
import io.grpc.Status;
import jakarta.validation.ConstraintViolationException;
import java.util.List;
import java.util.concurrent.Callable;
import org.apache.camel.Exchange;
import org.json.JSONException;
import org.json.JSONObject;
import org.mifos.connector.channel.camel.UnknownTenantException;
import org.mifos.connector.channel.gsma_api.GsmaP2PResponseDto;
import org.mifos.connector.exceptionmapper.RouteFailedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Turns the outcome of a payment start, or of a route, into the API's answer.
 *
 * <p>
 * The controllers only checked for a Zeebe rejection and answered 200 for every other failure, with a null
 * {@code transactionId}, so the caller couldn't tell a rejected request from an accepted one (PHEE-509).
 * </p>
 *
 * <p>
 * The rule callers rely on: <b>a 4xx means nothing was started; a 5xx means the outcome is unknown</b> (the workflow
 * may exist). The BFF's refund client and the idempotency claim (IdInterceptor) release on a 4xx and keep the request
 * pending on a 5xx, so a 4xx must never be answered when the workflow might have started.
 * </p>
 */
public final class RouteResults {

    private static final Logger LOGGER = LoggerFactory.getLogger(RouteResults.class);

    private RouteResults() {}

    /**
     * The started transaction's ID, or a {@link RouteFailedException} for the API to answer with:
     * <ul>
     * <li>invalid input, which every service finds before it starts anything: 400 with the violations;</li>
     * <li>an unknown tenant: 400;</li>
     * <li>a Zeebe error: by its gRPC code ({@link #zeebeFailure});</li>
     * <li>any other failure, or no transaction ID: 500.</li>
     * </ul>
     */
    public static GsmaP2PResponseDto started(Callable<String> start) {
        GsmaP2PResponseDto response = new GsmaP2PResponseDto();
        response.transactionId = attempt(start);
        if (response.transactionId == null || response.transactionId.isBlank()) {
            throw new RouteFailedException(500, error("The request started no transaction"));
        }
        return response;
    }

    /** {@link #started} for endpoints that answer no transaction ID. */
    static void run(Callable<?> start) {
        attempt(start);
    }

    /** What the call returns, or a {@link RouteFailedException} as {@link #started} throws it. */
    static <T> T attempt(Callable<T> start) {
        try {
            return start.call();
        } catch (Exception failure) {
            throw failed(failure);
        }
    }

    /** Throws a {@link RouteFailedException} if the route failed. */
    static void failIfRouteFailed(Exchange exchange) {
        Integer status = exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE, Integer.class);
        if (status != null && status >= 400) {
            throw new RouteFailedException(status, exchange.getIn().getBody(String.class));
        }
        Exception failure = exchange.getException() != null ? exchange.getException()
                : exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class);
        if (failure != null) {
            throw failed(failure);
        }
    }

    // a route's own handlers have answered invalid input before this sees it: these branches are for the services
    private static RouteFailedException failed(Exception failure) {
        if (failure instanceof ConstraintViolationException invalid) {
            return violations(invalid.getConstraintViolations().stream()
                    .map(violation -> violation.getPropertyPath() + " --- " + violation.getMessage()).toList());
        }
        // the last: the Zeebe client can't write the variables as JSON, so it sends nothing
        if (failure instanceof JsonProcessingException || failure instanceof NumberFormatException || failure instanceof JSONException
                || (failure instanceof InternalClientException && failure.getCause() instanceof JsonProcessingException)) {
            return violations(List.of("invalid request: " + failure.getClass().getSimpleName()));
        }
        if (failure instanceof UnknownTenantException unknown) {
            LOGGER.info("Request for unknown tenant {}", unknown.tenantId());
            return new RouteFailedException(400, error(unknown.getMessage()));
        }
        if (failure instanceof ClientStatusException zeebe) {
            return zeebeFailure(zeebe);
        }
        LOGGER.error("Request failed", failure);
        return new RouteFailedException(500, error("The request failed; its outcome is unknown"));
    }

    private static RouteFailedException violations(List<String> violations) {
        return new RouteFailedException(400, new JSONObject().put("violations", violations).toString());
    }

    /**
     * A Zeebe create-instance error, by its gRPC code. Only codes that mean the instance wasn't created are 4xx:
     * NOT_FOUND (the process isn't deployed) is 412, as before, and INVALID_ARGUMENT is 400. Every other code may leave
     * an instance behind (DEADLINE_EXCEEDED: the broker may have created it before the client gave up) and is 5xx,
     * outcome unknown. Before, every code was answered 412, so a timed-out transfer looked rejected and was retried.
     */
    public static RouteFailedException zeebeFailure(ClientStatusException failure) {
        Status.Code code = failure.getStatusCode();
        LOGGER.warn("Zeebe answered {} to a payment request", code);
        return switch (code) {
            case NOT_FOUND -> new RouteFailedException(412, error("The payment workflow isn't deployed"));
            case INVALID_ARGUMENT -> new RouteFailedException(400, error("Zeebe refused the request"));
            case RESOURCE_EXHAUSTED, UNAVAILABLE -> new RouteFailedException(503, error("Zeebe is unavailable; the outcome is unknown"));
            default -> new RouteFailedException(504, error("Zeebe didn't answer in time; the outcome is unknown"));
        };
    }

    private static String error(String message) {
        return new JSONObject().put("error", message).toString();
    }
}
