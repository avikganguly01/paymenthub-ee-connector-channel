package org.mifos.connector.channel.interceptor.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * The idempotency interceptor is what stops a repeated transfer being paid twice; it is registered here (PHEE-449).
 * WebMvcConfig is a WebMvcConfigurer, so Spring Boot's MVC auto-configuration stays on.
 */
class WebMvcConfigTest {

    /** Exposes the registry's interceptors, which are protected. */
    private static final class Registry extends InterceptorRegistry {

        List<Object> registered() {
            return getInterceptors();
        }
    }

    @Test
    void theIdempotencyInterceptorIsRegistered() {
        HandlerInterceptor idInterceptor = new HandlerInterceptor() {};
        WebMvcConfig config = new WebMvcConfig();
        ReflectionTestUtils.setField(config, "idInterceptor", idInterceptor);
        Registry registry = new Registry();

        config.addInterceptors(registry);

        // on every path: registered without patterns, so the registry hands back the interceptor itself
        assertThat(registry.registered()).containsExactly(idInterceptor);
    }

    @Test
    void itIsAConfigurerNotAReplacementForBootsMvcSetUp() {
        assertThat(new WebMvcConfig()).isInstanceOf(WebMvcConfigurer.class);
        assertThat(WebMvcConfig.class.getSuperclass()).isEqualTo(Object.class);
    }
}
