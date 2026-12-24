package org.mifos.connector.channel.camel.routes;

import org.mifos.connector.common.camel.ErrorHandlerRouteBuilder;
import org.springframework.stereotype.Component;

/** Holds no routes. It is still here because {@code IdInterceptor} autowires it. */
@Component
public class ChannelRouteBuilder extends ErrorHandlerRouteBuilder {

    @Override
    public void configure() {
        // no routes
    }
}
