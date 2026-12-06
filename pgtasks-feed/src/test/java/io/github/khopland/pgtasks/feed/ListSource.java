package io.github.khopland.pgtasks.feed;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.pgtasks.feed.source.Bounded;
import io.github.khopland.pgtasks.feed.source.CursorCodec;
import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.source.Lag;
import io.github.khopland.pgtasks.feed.source.Page;
import io.github.khopland.pgtasks.feed.source.SeeksToLatest;
import io.github.khopland.pgtasks.feed.source.TimeSeekable;

import org.jspecify.annotations.Nullable;

/**
 * A feed in memory: each partition a list of entries, the cursor an index into it. Counts reads,
 * notices two reads of one partition at once, and can hold a read until it is let go.
 */
final class ListSource implements CursorSource<String, Long>, SeeksToLatest<Long>, Bounded<String, Long>, TimeSeekable<Long>, Lag<Long> {

    /** When entry {@code i} of every partition was written: one a second from here. */
    static final Instant EPOCH = Instant.parse("2026-01-01T00:00:00Z");


    private final Map<String, List<String>> partitions = new ConcurrentHashMap<>();
    private final List<String> order = new CopyOnWriteArrayList<>();
    private final Map<String, AtomicInteger> reading = new ConcurrentHashMap<>();
    final AtomicInteger reads = new AtomicInteger();
    final AtomicBoolean overlapped = new AtomicBoolean();
    private volatile long readDelayMillis;
    private volatile boolean failing;
    private volatile @Nullable Hold hold;

    ListSource(String... partitions) {
        for (String partition : partitions) {
            add(partition);
        }
    }

    void add(String partition) {
        if (partitions.putIfAbsent(partition, new CopyOnWriteArrayList<>()) == null) {
            order.add(partition);
        }
    }

    /** Appends entries {@code <partition>:<index>} to a partition. */
    void append(String partition, int count) {
        List<String> entries = partitions.get(partition);
        synchronized (entries) {
            int from = entries.size();
            for (int i = 0; i < count; i++) {
                entries.add(partition + ":" + (from + i));
            }
        }
    }

    List<String> entries(String partition) {
        return List.copyOf(partitions.get(partition));
    }

    /** Makes every read throw, or not. */
    void failReads(boolean fail) {
        this.failing = fail;
    }

    void slowReads(long millis) {
        this.readDelayMillis = millis;
    }

    /** Holds the next read until {@link Hold#release()}. */
    Hold holdNextRead() {
        Hold next = new Hold();
        hold = next;
        return next;
    }

    @Override
    public List<String> partitions() {
        return List.copyOf(order);
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    @Override
    public Long beginning(String partition) {
        return 0L;
    }

    @Override
    public Long latest(String partition) {
        return (long) partitions.get(partition).size();
    }

    @Override
    public long behind(String partition, Long cursor) {
        return Math.max(0, partitions.get(partition).size() - cursor);
    }

    @Override
    public Long after(String partition, String entry) {
        return Long.parseLong(entry.substring(entry.indexOf(':') + 1)) + 1;
    }

    @Override
    public int compare(String partition, Long left, Long right) {
        return Long.compare(left, right);
    }

    @Override
    public Long at(String partition, Instant time) {
        long seconds = Duration.between(EPOCH, time).toMillis();
        long index = Math.max(0, (seconds + 999) / 1000);
        return Math.min(index, partitions.get(partition).size());
    }

    @Override
    public Page<String, Long> read(String partition, Long cursor, int max) throws Exception {
        AtomicInteger now = reading.computeIfAbsent(partition, ignored -> new AtomicInteger());
        if (now.incrementAndGet() > 1) {
            overlapped.set(true);
        }
        try {
            reads.incrementAndGet();
            if (failing) {
                throw new IllegalStateException("The feed can't be read");
            }
            Hold held = hold;
            if (held != null) {
                hold = null;
                held.reading.countDown();
                if (!held.released.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("A held read was never let go");
                }
            }
            if (readDelayMillis > 0) {
                Thread.sleep(readDelayMillis);
            }
            List<String> entries = partitions.get(partition);
            int from = Math.toIntExact(cursor);
            int to = Math.min(entries.size(), from + max);
            List<String> page = new ArrayList<>(entries.subList(Math.min(from, to), to));
            return Page.of(page, (long) Math.max(from, to), to < entries.size());
        } finally {
            now.decrementAndGet();
        }
    }

    static final class Hold {
        private final CountDownLatch reading = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        void awaitReading() throws InterruptedException {
            if (!reading.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("The held read never started");
            }
        }

        void release() {
            released.countDown();
        }
    }
}
