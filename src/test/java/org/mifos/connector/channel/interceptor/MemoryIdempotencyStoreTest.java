package org.mifos.connector.channel.interceptor;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class MemoryIdempotencyStoreTest {

    private final MutableClock clock = new MutableClock();

    private final MemoryIdempotencyStore store = new MemoryIdempotencyStore(clock, 100);

    @Test
    void putIfAbsentClaimsOnce() {
        assertThat(store.putIfAbsent("k", "PENDING:a", Duration.ofHours(1))).isTrue();
        assertThat(store.putIfAbsent("k", "PENDING:b", Duration.ofHours(1))).isFalse();
        assertThat(store.get("k")).isEqualTo("PENDING:a");
    }

    @Test
    void expiredClaimCanBeClaimedAgain() {
        store.putIfAbsent("k", "PENDING:a", Duration.ofHours(24));
        clock.advance(Duration.ofHours(24).plusSeconds(1));
        assertThat(store.get("k")).isNull();
        assertThat(store.putIfAbsent("k", "PENDING:b", Duration.ofHours(24))).isTrue();
    }

    @Test
    void settleReplacesValueAndTtlOnlyForTheOwner() {
        store.putIfAbsent("k", "PENDING:a", Duration.ofHours(1));
        assertThat(store.replaceIfEquals("k", "PENDING:b", "{json}", Duration.ofDays(30))).isFalse();
        assertThat(store.replaceIfEquals("k", "PENDING:a", "{json}", Duration.ofDays(30))).isTrue();
        clock.advance(Duration.ofHours(2));
        assertThat(store.get("k")).isEqualTo("{json}");
    }

    @Test
    void releaseDeletesOnlyForTheOwner() {
        store.putIfAbsent("k", "PENDING:a", Duration.ofHours(1));
        assertThat(store.removeIfEquals("k", "PENDING:b")).isFalse();
        assertThat(store.get("k")).isEqualTo("PENDING:a");
        assertThat(store.removeIfEquals("k", "PENDING:a")).isTrue();
        assertThat(store.get("k")).isNull();
    }

    @Test
    void concurrentClaimsHaveExactlyOneWinner() throws Exception {
        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<Boolean>> results = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            String token = "PENDING:" + i;
            results.add(pool.submit(() -> {
                go.await();
                return store.putIfAbsent("k", token, Duration.ofHours(1));
            }));
        }
        go.countDown();
        int winners = 0;
        for (Future<Boolean> r : results) {
            if (r.get(10, TimeUnit.SECONDS)) {
                winners++;
            }
        }
        pool.shutdownNow();
        assertThat(winners).isEqualTo(1);
    }

    @Test
    void capEvictsExpiredFirstThenTheOldestClaim() {
        MemoryIdempotencyStore capped = new MemoryIdempotencyStore(clock, 2);
        capped.putIfAbsent("a", "1", Duration.ofHours(1));
        capped.putIfAbsent("c", "1", Duration.ofHours(2));
        clock.advance(Duration.ofMinutes(90));
        capped.putIfAbsent("b", "1", Duration.ofMinutes(20));
        assertThat(capped.get("a")).isNull();
        assertThat(capped.get("c")).isEqualTo("1");
        assertThat(capped.get("b")).isEqualTo("1");

        capped.putIfAbsent("d", "1", Duration.ofHours(3));
        // c is the oldest live claim; b expires first but is newer
        assertThat(capped.get("c")).isNull();
        assertThat(capped.get("b")).isEqualTo("1");
        assertThat(capped.get("d")).isEqualTo("1");
    }

    static class MutableClock extends Clock {

        private Instant now = Instant.parse("2026-12-23T00:00:00Z");

        void advance(Duration d) {
            now = now.plus(d);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
