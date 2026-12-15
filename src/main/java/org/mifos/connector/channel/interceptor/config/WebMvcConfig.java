package org.mifos.connector.channel.interceptor.config;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * Registers the idempotency interceptor. A {@link WebMvcConfigurer}, not a {@code WebMvcConfigurationSupport} subclass:
 * extending that switches off Spring Boot's MVC auto-configuration, so the application's ObjectMapper, its other
 * WebMvcConfigurers and the spring.mvc.* settings were all ignored.
 */
@Component
public class WebMvcConfig implements WebMvcConfigurer, WebMvc {

    @Autowired
    HandlerInterceptor idInterceptor;

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(idInterceptor);
    }
}
