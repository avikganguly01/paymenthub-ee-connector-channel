package org.mifos.connector.channel.api.implementation;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import org.apache.camel.Exchange;
import org.json.JSONObject;
import org.mifos.connector.channel.camel.UnknownTenantException;
import org.mifos.connector.channel.gsma_api.GsmaP2PResponseDto;
import org.mifos.connector.exceptionmapper.RouteFailedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Turns the exchange a payment route left behind into the API's answer.
 *
 * <p>
 * The controllers only checked for a Zeebe rejection, then parsed whatever body the exchange held, with unknown fields
 * ignored, and answered 200. So a request the route rejected (bean validation, a bad format, an unknown tenant, any
 * other failure) got 200 with a null {@code transactionId}, and the caller couldn't tell it from an accepted one
 * (PHEE-509).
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
     * The started transaction's id, or a {@link RouteFailedException} for the API to answer with:
     * <ul>
     * <li>a status the route set (400 for invalid input): that status and body;</li>
     * <li>an unknown tenant: 400;</li>
     * <li>a Zeebe error: by its gRPC code ({@link #zeebeFailure});</li>
     * <li>any other route failure, or a body without a {@code transactionId}: 500.</li>
     * </ul>
     */
    public static GsmaP2PResponseDto transactionStarted(Exchange exchange, ObjectMapper objectMapper) throws JsonProcessingException {
        failIfRouteFailed(exchange);
        String body = exchange.getIn().getBody(String.class);
        GsmaP2PResponseDto response = body == null ? null : objectMapper.readValue(body, GsmaP2PResponseDto.class);
        if (response == null || response.transactionId == null || response.transactionId.isBlank()) {
            throw new RouteFailedException(500, error("The request started no transaction"));
        }
        return response;
    }

    /** Throws a {@link RouteFailedException} if the route failed; for endpoints that answer no transaction id. */
    static void failIfRouteFailed(Exchange exchange) {
        Integer status = exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE, Integer.class);
        if (status != null && status >= 400) {
            throw new RouteFailedException(status, exchange.getIn().getBody(String.class));
        }
        Exception failure = exchange.getException() != null ? exchange.getException()
                : exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class);
        if (failure == null) {
            return;
        }
        if (failure instanceof UnknownTenantException unknown) {
            LOGGER.info("Request for unknown tenant {}", unknown.tenantId());
            throw new RouteFailedException(400, error(unknown.getMessage()));
        }
        if (failure instanceof ClientStatusException zeebe) {
            throw zeebeFailure(zeebe);
        }
        LOGGER.error("Payment route failed", failure);
        throw new RouteFailedException(500, error("The request failed; its outcome is unknown"));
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
