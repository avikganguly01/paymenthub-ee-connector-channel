package org.mifos.connector.channel.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * The Redis instance used for idempotency, under the connector's own {@code redis.*} prefix.
 *
 * <p>
 * This is not Spring Data's {@code spring.data.redis}: the connector has always read its own {@code redis.*} keys and
 * the deployment sets them, so the names stay as they are.
 * </p>
 *
 * <p>
 * {@code redis.idempotency.apiList} is deliberately not bound here. It is still read by {@code IdInterceptor} through
 * {@code @Value}, and it is read incorrectly - moving it would silently change behaviour, which belongs in its own
 * ticket rather than in this change.
 * </p>
 *
 * @param host
 *            Redis host
 * @param port
 *            Redis port
 * @param password
 *            Redis password; the deployment supplies it from a secret, so a missing one is a mistake
 * @param database
 *            Redis database index
 * @param cacheRetencyDuration
 *            how long, in days, an idempotency key is kept
 * @param idempotency
 *            idempotency settings, {@code redis.idempotency.*}
 */

@Validated
@ConfigurationProperties(prefix = "redis")
public record ChannelRedisProperties(@NotNull String host, @NotNull Integer port, @NotNull String password, @NotNull Integer database,
        @NotNull Long cacheRetencyDuration, @NotNull @Valid Idempotency idempotency) {

    /**
     * Idempotency settings: {@code redis.idempotency.*}.
     *
     * @param enabled
     *            whether duplicate requests are rejected at all
     * @param keyFormat
     *            the order of the parts that make up the Redis key, joined by {@code _}: {@code clientCorrelationId},
     *            {@code batch} (the {@code X-BatchID} header, left out when absent), {@code tenant}, {@code api}
     * @param pendingTimeout
     *            how long the claim of a request that never completed is kept (the pod died, or Redis failed when the
     *            request finished). Until then, a repeat gets 409, which is safer than a second payment; an operator
     *            can delete the key to let it through. Keep it well above the callers' retry horizon (Zeebe re-delivers
     *            a job after 5 minutes by default).
     * @param optionalHeaderApiList
     *            paths where {@code X-CorrelationID} is optional: a request is checked only if it sends one. Not read
     *            from {@code apiList}, so a deployment that sets that list keeps these.
     */
    public record Idempotency(@NotNull Boolean enabled, @NotNull String keyFormat, @DefaultValue("24h") Duration pendingTimeout,
            Set<String> optionalHeaderApiList) {

        public Idempotency {
            if (optionalHeaderApiList == null) {
                optionalHeaderApiList = Set.of("/channel/gsma/transfer", "/channel/gsma/deposit");
            }
        }
    }
}
