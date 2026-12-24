package org.mifos.connector.exceptionmapper;

import static org.mifos.connector.channel.utils.ConnectorChannelEnum.INTERNAL_SERVER_OCCURRED;
import static org.mifos.connector.channel.utils.ConnectorChannelEnum.PROCESS_DEFINITION_NOT_FOUND;

import io.camunda.zeebe.client.api.command.ClientStatusException;
import org.json.JSONObject;
import org.mifos.connector.channel.camel.UnknownTenantException;
import org.mifos.connector.channel.model.GlobalExceptionMapperDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.ErrorResponse;
import org.springframework.web.HttpMediaTypeNotAcceptableException;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.ServletRequestBindingException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.NoHandlerFoundException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

@RestControllerAdvice
public class GlobalExceptionMapper {

    private static final Logger LOGGER = LoggerFactory.getLogger(GlobalExceptionMapper.class);

    @ExceptionHandler(ClientStatusException.class)
    public ResponseEntity<GlobalExceptionMapperDTO> handleClientStatusException(ClientStatusException ex) {
        GlobalExceptionMapperDTO exceptionMapperDTO = new GlobalExceptionMapperDTO(PROCESS_DEFINITION_NOT_FOUND.getValue(),
                PROCESS_DEFINITION_NOT_FOUND.getMessage());
        return ResponseEntity.status(HttpStatus.PRECONDITION_FAILED).body(exceptionMapperDTO);
    }

    /** A request naming a tenant this connector isn't configured for: 400 (PHEE-509). */
    @ExceptionHandler(UnknownTenantException.class)
    public ResponseEntity<String> handleUnknownTenant(UnknownTenantException ex) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).contentType(MediaType.APPLICATION_JSON)
                .body(new JSONObject().put("error", ex.getMessage()).toString());
    }

    /** A payment route's own failure: its status and body (PHEE-509). */
    @ExceptionHandler(RouteFailedException.class)
    public ResponseEntity<String> handleRouteFailed(RouteFailedException ex) {
        String body = ex.body() == null ? "" : ex.body();
        MediaType type = body.startsWith("{") || body.startsWith("[") ? MediaType.APPLICATION_JSON : MediaType.TEXT_PLAIN;
        return ResponseEntity.status(ex.status()).contentType(type).body(body);
    }

    /**
     * A body Spring couldn't read (broken JSON, a wrong type): 400, nothing was started. It fell to the handler below
     * and was a 500, which callers read as "outcome unknown" (PHEE-509).
     */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<GlobalExceptionMapperDTO> handleUnreadableBody(HttpMessageNotReadableException ex) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(new GlobalExceptionMapperDTO(INTERNAL_SERVER_OCCURRED.getValue(), "The request body isn't valid JSON for this API"));
    }

    /**
     * A request Spring refused before any handler ran: an unknown path (404), a method the path doesn't take (405), an
     * unsupported content type, a missing header or parameter (400). Nothing was started, so its own status, not 500
     * "outcome unknown", which told a client with a typo to hold or retry a payment; and no stack trace in the log. A
     * 406 is the exception: Spring finds it when it writes the answer, after the handler ran, so a payment may have
     * started.
     */
    @ExceptionHandler({ NoResourceFoundException.class, NoHandlerFoundException.class, HttpRequestMethodNotSupportedException.class,
            HttpMediaTypeNotSupportedException.class, HttpMediaTypeNotAcceptableException.class, ServletRequestBindingException.class })
    public ResponseEntity<GlobalExceptionMapperDTO> handleRefusedRequest(Exception ex) {
        ErrorResponse refused = (ErrorResponse) ex;
        HttpStatusCode status = refused.getStatusCode();
        LOGGER.info("Request refused with {}: {}", status.value(), ex.getMessage());
        String description = switch (status.value()) {
            case 404 -> "No such endpoint";
            case 405 -> "This endpoint doesn't take that method";
            default -> "The request isn't valid for this API";
        };
        // its headers too: a 405 must say which methods the path takes (Allow)
        return ResponseEntity.status(status).headers(refused.getHeaders())
                .body(new GlobalExceptionMapperDTO(INTERNAL_SERVER_OCCURRED.getValue(), description));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<GlobalExceptionMapperDTO> handleException(Exception ex) {
        // logged here, not returned: the message can name internal classes
        LOGGER.error("Request failed", ex);
        GlobalExceptionMapperDTO exceptionMapperDTO = new GlobalExceptionMapperDTO(INTERNAL_SERVER_OCCURRED.getValue(),
                "The request failed; its outcome is unknown");
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(exceptionMapperDTO);
    }
}
