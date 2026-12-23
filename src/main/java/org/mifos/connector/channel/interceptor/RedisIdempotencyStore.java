package org.mifos.connector.channel.interceptor;

import java.time.Duration;
import java.util.List;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

public class RedisIdempotencyStore implements IdempotencyStore {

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

    private final RedisTemplate<String, String> template;

    public RedisIdempotencyStore(RedisTemplate<String, String> template) {
        this.template = template;
    }

    @Override
    public boolean putIfAbsent(String key, String value, Duration ttl) {
        return Boolean.TRUE.equals(template.opsForValue().setIfAbsent(key, value, ttl));
    }

    @Override
    public String get(String key) {
        return template.opsForValue().get(key);
    }

    @Override
    public boolean replaceIfEquals(String key, String expected, String value, Duration ttl) {
        return Long.valueOf(1).equals(template.execute(SETTLE, List.of(key), expected, value, String.valueOf(ttl.toSeconds())));
    }

    @Override
    public boolean removeIfEquals(String key, String expected) {
        return Long.valueOf(1).equals(template.execute(RELEASE, List.of(key), expected));
    }
}
