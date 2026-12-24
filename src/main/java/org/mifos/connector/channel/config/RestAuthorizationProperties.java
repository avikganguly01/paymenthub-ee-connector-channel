package org.mifos.connector.channel.config;

import jakarta.validation.constraints.NotNull;
import java.util.List;
import org.mifos.connector.common.camel.EndpointSetting;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * The authorization server this connector talks to: {@code rest.authorization.*}.
 *
 * <p>
 * Channel can't check a caller's token, so it refuses to start when {@code enabled} is on and {@code settings} lists
 * paths to protect: they would be open.
 * </p>
 *
 * @param host
 *            base URL of the authorization server
 * @param header
 *            the Authorization header value used when asking for a token
 * @param enabled
 *            whether core's token check is switched on
 * @param settings
 *            the paths a deployment wants protected
 */

@Validated
@ConfigurationProperties(prefix = "rest.authorization")
public record RestAuthorizationProperties(@NotNull String host, @NotNull String header, boolean enabled, List<EndpointSetting> settings) {

    public RestAuthorizationProperties {
        if (enabled && settings != null && !settings.isEmpty()) {
            throw new IllegalStateException("Channel can't check tokens, so the paths in rest.authorization.settings would be open. "
                    + "Remove rest.authorization.settings and protect those paths in front of channel.");
        }
    }
}
