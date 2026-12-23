package org.mifos.connector.channel.interceptor;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/** Idempotency claims kept inside this JVM: a bounded map whose entries expire, for a single instance. */
public class MemoryIdempotencyStore implements IdempotencyStore {

    private record Entry(String value, Instant expiresAt) {
    }

    private final Clock clock;

    private final int maxEntries;

    private final Map<String, Entry> entries = new HashMap<>();

    public MemoryIdempotencyStore(Clock clock, int maxEntries) {
        this.clock = clock;
        this.maxEntries = maxEntries;
    }

    @Override
    public synchronized boolean putIfAbsent(String key, String value, Duration ttl) {
        if (live(key) != null) {
            return false;
        }
        if (entries.size() >= maxEntries) {
            makeRoom();
        }
        entries.put(key, entry(value, ttl));
        return true;
    }

    @Override
    public synchronized String get(String key) {
        Entry e = live(key);
        return e == null ? null : e.value();
    }

    @Override
    public synchronized boolean replaceIfEquals(String key, String expected, String value, Duration ttl) {
        Entry e = live(key);
        if (e == null || !e.value().equals(expected)) {
            return false;
        }
        entries.put(key, entry(value, ttl));
        return true;
    }

    @Override
    public synchronized boolean removeIfEquals(String key, String expected) {
        Entry e = live(key);
        if (e == null || !e.value().equals(expected)) {
            return false;
        }
        entries.remove(key);
        return true;
    }

    private Entry entry(String value, Duration ttl) {
        return new Entry(value, clock.instant().plus(ttl));
    }

    /** The entry if it has not expired; an expired one is removed and counts as absent. */
    private Entry live(String key) {
        Entry e = entries.get(key);
        if (e != null && !e.expiresAt().isAfter(clock.instant())) {
            entries.remove(key);
            return null;
        }
        return e;
    }

    private void makeRoom() {
        Instant now = clock.instant();
        entries.values().removeIf(e -> !e.expiresAt().isAfter(now));
        if (entries.size() >= maxEntries) {
            // ponytail: O(n) scan only when full
            entries.entrySet().stream().min(Map.Entry.comparingByValue(java.util.Comparator.comparing(Entry::expiresAt)))
                    .ifPresent(e -> entries.remove(e.getKey()));
        }
    }
}
