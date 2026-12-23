package org.mifos.connector.channel.interceptor.config;

import java.time.Clock;
import org.mifos.connector.channel.interceptor.IdempotencyStore;
import org.mifos.connector.channel.interceptor.MemoryIdempotencyStore;
import org.mifos.connector.channel.interceptor.RedisIdempotencyStore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.RedisTemplate;

@Configuration
public class IdempotencyStoreConfig {

    // ponytail: fixed cap, enough for one desktop or SMB instance; make it a property if a deployment needs more
    static final int MEMORY_MAX_ENTRIES = 100_000;

    @Bean
    @ConditionalOnProperty(name = "redis.idempotency.store", havingValue = "redis", matchIfMissing = true)
    IdempotencyStore redisIdempotencyStore(RedisTemplate<String, String> redisTemplate) {
        return new RedisIdempotencyStore(redisTemplate);
    }

    @Bean
    @ConditionalOnProperty(name = "redis.idempotency.store", havingValue = "memory")
    IdempotencyStore memoryIdempotencyStore() {
        return new MemoryIdempotencyStore(Clock.systemUTC(), MEMORY_MAX_ENTRIES);
    }
}
