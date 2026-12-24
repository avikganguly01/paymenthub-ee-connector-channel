package org.mifos.connector.channel.interceptor.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;
import org.mifos.connector.channel.config.ChannelRedisProperties;
import org.mifos.connector.channel.interceptor.IdempotencyStore;
import org.mifos.connector.channel.interceptor.MemoryIdempotencyStore;
import org.mifos.connector.channel.interceptor.RedisIdempotencyStore;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.data.redis.core.RedisTemplate;

class IdempotencyStoreConfigTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner().withUserConfiguration(IdempotencyStoreConfig.class);

    @Test
    void defaultsToRedis() {
        runner.withBean("redisTemplate", RedisTemplate.class, () -> mock(RedisTemplate.class))
                .run(ctx -> assertThat(ctx.getBean(IdempotencyStore.class)).isInstanceOf(RedisIdempotencyStore.class));
    }

    @Test
    void memoryNeedsNoRedis() {
        runner.withPropertyValues("redis.idempotency.store=memory").run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx.getBean(IdempotencyStore.class)).isInstanceOf(MemoryIdempotencyStore.class);
        });
    }

    @Test
    void theClientForTheRedisStoreIsShipped() {
        var redis = new ChannelRedisProperties("localhost", 6379, "", 0, 1L, null);
        new RedisRouteConfig(redis).setupConnector().afterPropertiesSet();
    }
}
