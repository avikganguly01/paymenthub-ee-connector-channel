package org.mifos.connector.channel.interceptor.config;

import org.mifos.connector.channel.interceptor.IdempotencyStore;
import org.mifos.connector.channel.interceptor.RedisIdempotencyStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.RedisTemplate;

@Configuration
public class IdempotencyStoreConfig {

    @Bean
    IdempotencyStore redisIdempotencyStore(RedisTemplate<String, String> redisTemplate) {
        return new RedisIdempotencyStore(redisTemplate);
    }
}
