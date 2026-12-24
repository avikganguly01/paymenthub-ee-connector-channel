package org.mifos.connector;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.swagger.v3.oas.annotations.OpenAPIDefinition;
import io.swagger.v3.oas.annotations.info.Info;
import org.mifos.connector.channel.config.ChannelRedisProperties;
import org.mifos.connector.channel.interceptor.config.RedisRouteConfig;
import org.mifos.connector.common.webclient.RestClients;
import org.mifos.connector.gsmastub.api.ApiOriginFilter;
import org.mifos.connector.gsmastub.configuration.CustomInstantDeserializer;
import org.mifos.connector.gsmastub.configuration.LocalDateConverter;
import org.mifos.connector.gsmastub.configuration.LocalDateTimeConverter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.jedis.JedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.GenericToStringSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.format.FormatterRegistry;
import org.springframework.http.HttpStatusCode;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import org.threeten.bp.Instant;
import org.threeten.bp.LocalDate;
import org.threeten.bp.OffsetDateTime;
import org.threeten.bp.ZonedDateTime;

@SpringBootApplication
@ConfigurationPropertiesScan("org.mifos.connector.channel.config")
@OpenAPIDefinition(info = @Info(title = "Channel connector APIs"))
public class ChannelConnectorApplication {

    @Autowired
    RedisRouteConfig redisRouteConfig;

    private final int redisDatabase;

    public ChannelConnectorApplication(ChannelRedisProperties redisProperties) {
        this.redisDatabase = redisProperties.database();
    }

    @Bean
    public ObjectMapper objectMapper() {
        JavaTimeModule javaTimeModule = new JavaTimeModule();
        javaTimeModule.addDeserializer(Instant.class, CustomInstantDeserializer.INSTANT);
        javaTimeModule.addDeserializer(OffsetDateTime.class, CustomInstantDeserializer.OFFSET_DATE_TIME);
        javaTimeModule.addDeserializer(ZonedDateTime.class, CustomInstantDeserializer.ZONED_DATE_TIME);
        /* javaTimeModule.addSerializer(LocalDate.class, new CustomInstantDeserializer.LocalDateSerializer()); */
        javaTimeModule.addDeserializer(LocalDate.class, new CustomInstantDeserializer.LocalDateDeserializer());
        ObjectMapper objectMapper = new ObjectMapper();
        objectMapper.registerModule(javaTimeModule);
        objectMapper.configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false);
        return objectMapper.setSerializationInclusion(JsonInclude.Include.NON_NULL)
                .configure(DeserializationFeature.ACCEPT_SINGLE_VALUE_AS_ARRAY, true)
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    /** For every HTTP call. An error answer is thrown without its body, because exceptions end up in the log. */
    @Bean
    public RestClient restClient() {
        return RestClients.builder().defaultStatusHandler(HttpStatusCode::isError, (request, response) -> {
            throw new RestClientException("HTTP " + response.getStatusCode().value() + " from " + request.getURI().getPath());
        }).build();
    }

    @Configuration
    static class CustomDateConfig implements WebMvcConfigurer {

        @Override
        public void addFormatters(FormatterRegistry registry) {
            registry.addConverter(new LocalDateConverter("yyyy-MM-dd"));
            registry.addConverter(new LocalDateTimeConverter("yyyy-MM-dd'T'HH:mm:ss.SSS"));
            // registry.addConverter(new LocalDateTimeConverter("yyyy-MM-dd'T'HH:mm:ss.SSSXXX"));
        }
    }

    @Bean
    @ConditionalOnProperty(name = "redis.idempotency.store", havingValue = "redis", matchIfMissing = true)
    JedisConnectionFactory jedisConnectionFactory() {
        JedisConnectionFactory jedisConnectionFactory = redisRouteConfig.setupConnector();
        jedisConnectionFactory.setDatabase(redisDatabase);
        return jedisConnectionFactory;
    }

    @Bean
    @ConditionalOnProperty(name = "redis.idempotency.store", havingValue = "redis", matchIfMissing = true)
    public RedisTemplate<String, String> redisTemplate() {
        RedisTemplate<String, String> template = new RedisTemplate<>();
        template.setKeySerializer(new StringRedisSerializer());
        template.setValueSerializer(new GenericToStringSerializer<>(String.class));
        template.setConnectionFactory(jedisConnectionFactory());
        return template;
    }

    @Bean
    public FilterRegistrationBean<ApiOriginFilter> apiOriginFilter() {
        FilterRegistrationBean<ApiOriginFilter> registration = new FilterRegistrationBean<>();
        registration.setFilter(new ApiOriginFilter());
        registration.addUrlPatterns("/**");
        registration.setName("apiOriginFilter");
        registration.setOrder(Integer.MIN_VALUE + 1);
        return registration;
    }

    public static void main(String[] args) {
        SpringApplication.run(ChannelConnectorApplication.class, args);
    }
}
