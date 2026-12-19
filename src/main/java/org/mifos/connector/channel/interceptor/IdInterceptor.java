package org.mifos.connector.channel.interceptor;

import static org.mifos.connector.channel.camel.config.CamelProperties.BATCH_ID_HEADER;
import static org.mifos.connector.channel.camel.config.CamelProperties.CLIENTCORRELATIONID;
import static org.mifos.connector.channel.camel.config.CamelProperties.PROGRAM_BATCH_ID_HEADER;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.apache.commons.lang3.StringUtils;
import org.mifos.connector.channel.camel.routes.ChannelRouteBuilder;
import org.mifos.connector.channel.config.ChannelRedisProperties;
import org.mifos.connector.common.channel.dto.PhErrorDTO;
import org.mifos.connector.common.exception.PaymentHubError;
import org.mifos.connector.common.exception.PaymentHubErrorCategory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

@Component
@Primary
public class IdInterceptor implements HandlerInterceptor {

    @Autowired
    ChannelRouteBuilder channelRouteBuilder;

    private final Boolean redisIdempotencyEnabled;

    // Spring splits a comma-separated value into the Set (and trims each entry). The previous
    // "${redis.idempotency.apiList}.split(',')" appended the literal text ".split(',')" to the value, so the last
    // API in the list never matched.
    @Value("${redis.idempotency.apiList}")
    private Set<String> apiList;

    private final String keyFormat;

    private final long cacheRetencyDuration;

    @Autowired
    public RedisTemplate<String, String> redisTemplate;

    private final Logger logger = LoggerFactory.getLogger(this.getClass());

    /** The prefix of a key whose request is still running; the rest is the request's own token. */
    static final String PENDING = "PENDING:";

    /** Keeps the claim with the response, if the key still holds this request's token. */
    private static final RedisScript<Long> SETTLE = RedisScript.of("""
            if redis.call('GET', KEYS[1]) == ARGV[1] then
              redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
              return 1
            end
            return 0""", Long.class);

    /** Deletes the claim, if the key still holds this request's token. */
    private static final RedisScript<Long> RELEASE = RedisScript.of("""
            if redis.call('GET', KEYS[1]) == ARGV[1] then
              return redis.call('DEL', KEYS[1])
            end
            return 0""", Long.class);

    private final Duration pendingTimeout;

    /** Set on a replayed response. */
    public static final String REPLAY_HEADER = "X-Idempotent-Replay";

    /** Request attribute: the Redis key this request claimed. */
    public static final String CLAIMED_KEY = IdInterceptor.class.getName() + ".claimedKey";

    /** Request attribute: this request's claim token. */
    static final String CLAIM_TOKEN = IdInterceptor.class.getName() + ".claimToken";

    /** Request attribute: the response body, as JSON, set by {@link IdempotentResponseCapture}. */
    public static final String RESPONSE_BODY = IdInterceptor.class.getName() + ".responseBody";

    public IdInterceptor(ChannelRedisProperties redisProperties) {
        this.redisIdempotencyEnabled = redisProperties.idempotency().enabled();
        this.keyFormat = redisProperties.idempotency().keyFormat();
        this.cacheRetencyDuration = redisProperties.cacheRetencyDuration();
        this.pendingTimeout = redisProperties.idempotency().pendingTimeout();
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {

        if (redisIdempotencyEnabled) {
            if (apiList.contains(request.getRequestURI())) {
                logger.debug("redis idempotency is enabled for this api,checking for idempotency");
                return checkIdempotency(request, response);
            } else {
                logger.debug("redis idempotency is disabled for this api,proceeding with request");
            }
            return true;
        } else {
            logger.debug("redis idempotency is disabled,proceeding with request");
        }
        return true;
    }

    /**
     * Claims the request's key, or answers a repeat.
     *
     * <p>
     * The claim is one atomic {@code SET NX}, so of two requests with the same key exactly one goes ahead. It is held
     * under a token of its own while the request runs; {@link #afterCompletion} then either keeps it for
     * {@code redis.cacheRetencyDuration} days with the response it gave, or deletes it if the request failed, so that
     * the caller can retry. A claim that is never settled (the pod died) expires after
     * {@code redis.idempotency.pendingTimeout}; until then a repeat gets 409.
     * </p>
     *
     * <p>
     * A repeat of a completed request gets that request's response again, with {@value #REPLAY_HEADER}: true. So a
     * re-delivered bulk init-sub-batch job sees each transaction's original {@code transactionId} instead of an error,
     * and nothing is paid twice. A repeat while the first is still running gets 409.
     * </p>
     */
    private boolean checkIdempotency(HttpServletRequest request, HttpServletResponse response) throws IOException {
        String correlationId = request.getHeader(CLIENTCORRELATIONID);
        if (StringUtils.isBlank(correlationId)) {
            logger.debug("X-CorrelationID is missing,attaching error dto to response");
            PhErrorDTO errorDTO = new PhErrorDTO.PhErrorDTOBuilder(PaymentHubError.MandatoryValueNotSupplied)
                    .addErrorParameter(CLIENTCORRELATIONID, "X-CorrelationID")
                    .developerMessage("Pass the valid header value for " + CLIENTCORRELATIONID).build();
            createError(response, errorDTO);
            return false;
        }
        logger.debug("X-CorrelationID value is {}", correlationId);
        switch (claim(request.getHeader("Platform-TenantId"), correlationId, batchOf(request), request.getRequestURI())) {
            case Claim.Claimed claimed -> {
                request.setAttribute(CLAIMED_KEY, claimed.key());
                request.setAttribute(CLAIM_TOKEN, claimed.token());
                return true;
            }
            case Claim.Released released -> {
                writeConflict(response, correlationId, "A request with this " + CLIENTCORRELATIONID + " has just finished; retry it");
                return false;
            }
            case Claim.Pending pending -> {
                logger.info("Request with {} {} is still being processed; answering 409", CLIENTCORRELATIONID, correlationId);
                writeConflict(response, correlationId, "A request with this " + CLIENTCORRELATIONID + " is still being processed");
                return false;
            }
            case Claim.Answered answered -> {
                logger.info("Repeated request with {} {}; replaying its response", CLIENTCORRELATIONID, correlationId);
                response.setStatus(answered.status());
                response.setContentType(MediaType.APPLICATION_JSON_VALUE);
                response.setHeader(CLIENTCORRELATIONID, correlationId);
                response.setHeader(REPLAY_HEADER, "true");
                response.getWriter().write(answered.body());
                return false;
            }
            case Claim.Used used -> {
                logger.debug("X-CorrelationID exists already in redis,attaching error dto to response");
                PhErrorDTO errorDTO = new PhErrorDTO.PhErrorDTOBuilder(PaymentHubError.TransactionExistsError)
                        .addErrorParameter(CLIENTCORRELATIONID, correlationId)
                        .developerMessage("Pass the valid header value for " + CLIENTCORRELATIONID).build();
                createError(response, errorDTO);
                response.setHeader(CLIENTCORRELATIONID, correlationId);
                return false;
            }
        }
    }

    /** Whether repeated requests are checked at all ({@code redis.idempotency.enabled}). */
    public boolean enabled() {
        return redisIdempotencyEnabled;
    }

    /**
     * What a request with this key found: claimed for this caller, or what an earlier request with the same key left.
     * The HTTP API claims through {@link #preHandle}; a Zeebe worker that starts a transfer without an HTTP request
     * (vouchers' call-transfer-API, PHEE-578) claims here, so that a repeat of its job starts nothing. A
     * {@link Claim.Claimed} claim must be settled with {@link #settle}.
     */
    public Claim claim(String tenant, String correlationId, String batchId, String api) {
        String key = createRedisKey(tenant, correlationId, batchId, api, keyFormat);
        String token = PENDING + UUID.randomUUID();
        String existing = null;
        // twice: if the key disappears between SET NX and GET (released, or expired), the second SET NX can claim it
        for (int attempt = 0; attempt < 2 && existing == null; attempt++) {
            if (Boolean.TRUE.equals(redisTemplate.opsForValue().setIfAbsent(key, token, pendingTimeout))) {
                return new Claim.Claimed(key, token);
            }
            existing = redisTemplate.opsForValue().get(key);
        }
        if (existing == null) {
            return new Claim.Released();
        }
        if (existing.startsWith(PENDING)) {
            return new Claim.Pending();
        }
        StoredResponse stored = StoredResponse.parse(existing);
        // a key written before PHEE-518 holds only the correlation id: no response to replay
        return stored == null ? new Claim.Used() : new Claim.Answered(stored.status(), stored.body());
    }

    /**
     * Keeps the claim with the response if the request succeeded, or deletes it so that the caller can retry.
     */
    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) {
        if (!(request.getAttribute(CLAIMED_KEY) instanceof String key) || !(request.getAttribute(CLAIM_TOKEN) instanceof String token)) {
            return;
        }
        String body = request.getAttribute(RESPONSE_BODY) instanceof String s ? s : "";
        settle(new Claim.Claimed(key, token), response.getStatus(), body, ex);
    }

    /**
     * Settles a claim by the answer its request got: a 2xx with a {@code transactionId} keeps the response for
     * {@code redis.cacheRetencyDuration} days, for a repeat to be given; a 4xx (nothing was started) deletes the claim,
     * so that the caller can retry; a 5xx or an exception (the outcome is unknown) leaves it pending.
     */
    public void settle(Claim.Claimed claim, int status, String body, Exception ex) {
        String key = claim.key();
        try {
            if (ex == null && status >= 200 && status < 300 && hasTransactionId(body)) {
                String stored = new StoredResponse(status, body).toJson();
                long seconds = Duration.ofDays(cacheRetencyDuration).toSeconds();
                if (!Long.valueOf(1).equals(redisTemplate.execute(SETTLE, List.of(key), claim.token(), stored, String.valueOf(seconds)))) {
                    logger.error("Idempotency key {} no longer held this request's claim; its response was not kept", key);
                }
            } else if (ex != null || status >= 500) {
                // a 5xx means the outcome is unknown: the workflow may have started (a Zeebe timeout, PHEE-509).
                // Releasing would let a repeat start it again, so the claim stays pending: a repeat gets 409 until
                // redis.idempotency.pendingTimeout, or until an operator checks the transfer and deletes the key
                logger.warn("Request with key {} answered {}: outcome unknown, its idempotency claim stays pending", key,
                        ex != null ? 500 : status);
            } else {
                // a 4xx (nothing was started), or a 200 without a transactionId (before PHEE-509 the controllers
                // answered 200 when their route failed before starting anything): the caller may retry
                logger.info("Request with key {} answered {} without starting anything; releasing its idempotency claim", key, status);
                redisTemplate.execute(RELEASE, List.of(key), claim.token());
            }
        } catch (RuntimeException e) {
            // the response has been sent; the claim stays PENDING until redis.idempotency.pendingTimeout, so a repeat
            // gets 409
            logger.error("Could not settle idempotency key {} after a {} response; it stays pending", key, status, e);
        }
    }

    /** What {@link #claim} found under a request's key. */
    public sealed interface Claim {

        /** The key is this caller's: it goes ahead, then calls {@link IdInterceptor#settle}. */
        record Claimed(String key, String token) implements Claim {
        }

        /** A request with this key is still running, or ended with its outcome unknown. */
        record Pending() implements Claim {
        }

        /** The key was released between the claim and the read; the caller may retry. */
        record Released() implements Claim {
        }

        /** A request with this key completed with this response. */
        record Answered(int status, String body) implements Claim {
        }

        /** A key written before PHEE-518, holding only the correlation id: used, with no response to replay. */
        record Used() implements Claim {
        }
    }

    private static boolean hasTransactionId(String body) {
        try {
            JsonNode id = StoredResponse.MAPPER.readTree(body).path("transactionId");
            return id.isTextual() && !id.asText().isBlank();
        } catch (JsonProcessingException e) {
            return false;
        }
    }

    private void writeConflict(HttpServletResponse response, String correlationId, String message) throws IOException {
        PhErrorDTO errorDTO = new PhErrorDTO.PhErrorDTOBuilder(PaymentHubError.TransactionExistsError)
                .addErrorParameter(CLIENTCORRELATIONID, correlationId).developerMessage(message).build();
        response.setStatus(HttpServletResponse.SC_CONFLICT);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setHeader(CLIENTCORRELATIONID, correlationId);
        response.getWriter().write(getObjectMapper().writeValueAsString(errorDTO));
    }

    /** A completed request's response, as kept in Redis. */
    record StoredResponse(int status, String body) {

        private static final ObjectMapper MAPPER = new ObjectMapper();

        String toJson() {
            try {
                return MAPPER.writeValueAsString(this);
            } catch (JsonProcessingException e) {
                throw new IllegalStateException(e);
            }
        }

        /** The stored response, or null for a value that isn't one (a key written before PHEE-518). */
        static StoredResponse parse(String value) {
            if (!value.startsWith("{")) {
                return null;
            }
            try {
                return MAPPER.readValue(value, StoredResponse.class);
            } catch (JsonProcessingException e) {
                return null;
            }
        }
    }

    /**
     * The key's {@code batch} part, used only when {@code redis.idempotency.keyFormat} includes {@code batch} (the
     * shipped key is per tenant, which already stops a repeat in any batch: #156). Then it is the programme batch for a
     * row of a handed-off crediting batch, else {@code X-BatchID}: a hand-off started twice pays the same rows in two
     * crediting batches, each with its own sub-batch IDs, and keyed by those every row was paid twice (PHEE-486).
     */
    static String batchOf(HttpServletRequest request) {
        String programBatchId = request.getHeader(PROGRAM_BATCH_ID_HEADER);
        return StringUtils.isNotBlank(programBatchId) ? programBatchId : request.getHeader(BATCH_ID_HEADER);
    }

    private String createRedisKey(String tenant, String correlationId, String batchId, String requestURI, String keyFormat) {
        if (keyFormat.isBlank()) {
            logger.info("redis key format is empty,using default key format as {tenant}{clientCorrelationId}");
            keyFormat = tenant + correlationId;
        } else if (!keyFormat.isBlank()) {
            List<String> keyFormatList = Arrays.asList(keyFormat.split("_"));
            String outputString = "";
            for (String keyFormatStr : keyFormatList) {
                if (keyFormatStr.equals("tenant") && StringUtils.isNotBlank(tenant)) {
                    outputString = outputString + tenant + "_";
                } else if (keyFormatStr.equals("clientCorrelationId") && StringUtils.isNotBlank(correlationId)) {
                    outputString = outputString + correlationId + "_";
                } else if (keyFormatStr.equals("batch") && StringUtils.isNotBlank(batchId)) {
                    outputString = outputString + batchId + "_";
                } else if (keyFormatStr.equals("api") && StringUtils.isNotBlank(requestURI)) {
                    outputString = outputString + requestURI + "_";
                }
                keyFormat = StringUtils.chop(outputString);
            }
        } else {
            throw new RuntimeException(String.format("Invalid key format %s", keyFormat));
        }

        logger.debug("redis key is {}", keyFormat);
        return keyFormat;
    }

    public void createError(HttpServletResponse response, PhErrorDTO errorDTO) {
        if (errorDTO.getErrorCategory().equals(PaymentHubErrorCategory.System.name())) {
            response.setStatus(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
        } else {
            response.setStatus(HttpServletResponse.SC_BAD_REQUEST);
        }
        try {
            response.getWriter().write(getObjectMapper().writeValueAsString(errorDTO));
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public ObjectMapper getObjectMapper() {
        ObjectMapper objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
        objectMapper.configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false);
        objectMapper.setVisibilityChecker(objectMapper.getSerializationConfig().getDefaultVisibilityChecker()
                .withFieldVisibility(JsonAutoDetect.Visibility.ANY).withGetterVisibility(JsonAutoDetect.Visibility.NONE));
        return objectMapper.setSerializationInclusion(JsonInclude.Include.NON_NULL)
                .configure(DeserializationFeature.ACCEPT_SINGLE_VALUE_AS_ARRAY, true)
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

}
