package org.mifos.connector.channel.interceptor;

import java.time.Duration;

/** Where {@link IdInterceptor} keeps its idempotency claims and the responses it settles them with. */
public interface IdempotencyStore {

    /** Stores the value with a time to live if the key is free; true if it did. */
    boolean putIfAbsent(String key, String value, Duration ttl);

    /** The value under the key, or null. */
    String get(String key);

    /** Replaces the value, and its time to live, if the key still holds {@code expected}; true if it did. */
    boolean replaceIfEquals(String key, String expected, String value, Duration ttl);

    /** Deletes the key if it still holds {@code expected}; true if it did. */
    boolean removeIfEquals(String key, String expected);
}
