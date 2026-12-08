package io.github.khopland.pgtasks.feed.source;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads a {@link LiveSource} as a feed, at most once: one node at a time listens to a partition,
 * keeps what arrives in a buffer, and hands it over page by page.
 *
 * <pre>{@code
 * LiveBridge<String> prices = LiveBridge.builder((partition, sink) -> redis.subscribe("prices", sink)).build();
 * Feeds.of(Feed.builder("prices", prices)
 *     .into(PRICES, price -> Creation.of("prices", price))
 *     .pollInterval(Duration.ofMillis(200))
 *     .build());
 * }</pre>
 *
 * <p>A node starts listening to a partition when it reads it, and a read waits up to
 * {@linkplain Builder#waitTime the wait time} for something to arrive. Between reads, messages wait
 * in the buffer; set the feed's poll interval low, since they wait at least that long. The cursor
 * names the listening that handed over last, the last message it handed over, and when. Polls of
 * a partition can land on any node, so a node whose read finds a cursor another node wrote within
 * {@linkplain Builder#takeoverAfter the takeover time} leaves the partition to that node, and stops
 * listening. Once a cursor has been still that long, as when its node stopped or nothing arrived,
 * the next node to read takes the partition over; if the other node still listens, the first of
 * them to hand something over keeps it. A node stops listening to a partition it hasn't read for
 * {@linkplain Builder#idleTimeout the idle timeout}, as when polls stop landing on it.
 *
 * <p>A page whose commit fails is handed over again from the buffer, and of two nodes that read the
 * same messages, only the first to commit hands them over. But a node that takes a partition over,
 * or reads it from the beginning after a reset, throws away what it had buffered, since it may
 * have been handed over already. So what
 * arrives while no node listens, what a node buffered when it gives a partition up or takes one
 * over, and what overflows {@linkplain Builder#buffer the buffer} (the oldest first) is lost, and
 * {@link #dropped()} counts what was thrown away. Nothing is handed over twice, unless the source
 * sends it twice.
 *
 * <p>Since the feed has no position to go back to, it can't be replayed or checked with the cursor
 * TCK, and moving it only makes the next node to read take it over, from then on.
 *
 * @param <E> what a message is
 */
public final class LiveBridge<E> implements CursorSource<E, String> {

    /** How many messages a partition buffers unless set. */
    public static final int DEFAULT_BUFFER = 10_000;

    private static final Logger LOGGER = LoggerFactory.getLogger(LiveBridge.class);

    private final LiveSource<E> live;
    private final int buffer;
    private final Duration waitTime;
    private final Duration takeoverAfter;
    private final Duration idleTimeout;
    private final Map<String, Listening<E>> listening = new ConcurrentHashMap<>();
    private final AtomicLong dropped = new AtomicLong();
    private final Object lifecycle = new Object();
    private int opened;
    private @Nullable ScheduledExecutorService reaper;

    private LiveBridge(Builder<E> builder) {
        this.live = builder.live;
        this.buffer = builder.buffer;
        this.waitTime = builder.waitTime;
        this.takeoverAfter = builder.takeoverAfter;
        this.idleTimeout = builder.idleTimeout;
    }

    /** Starts a bridge to this source. */
    public static <E> Builder<E> builder(LiveSource<E> live) {
        return new Builder<>(live);
    }

    /** The source listened to. */
    public LiveSource<E> live() {
        return live;
    }

    /** How many messages this node has thrown away: overflowed, buffered when another node took over, or buffered when it stopped listening. */
    public long dropped() {
        return dropped.get();
    }

    /** The partitions this node listens to now. */
    public List<String> listening() {
        return List.copyOf(listening.keySet());
    }

    /** The live source's description, marked live. */
    @Override
    public String description() {
        return live.description() + ", live";
    }

    @Override
    public List<String> partitions() throws Exception {
        return live.partitions();
    }

    /** Opens the source, and starts closing listenings that go unread. */
    @Override
    public void open() throws Exception {
        live.open();
        synchronized (lifecycle) {
            if (opened++ == 0) {
                ScheduledExecutorService started = Executors.newSingleThreadScheduledExecutor(
                    task -> Thread.ofPlatform().daemon().name("pgtasks-feed-live").unstarted(task));
                long period = Math.max(10, idleTimeout.toMillis() / 4);
                ScheduledFuture<?> _ = started.scheduleWithFixedDelay(this::closeIdle, period, period, TimeUnit.MILLISECONDS);
                reaper = started;
            }
        }
    }

    /** Stops listening to every partition, once every engine that opened it has closed it, and closes the source. */
    @Override
    public void close() throws Exception {
        synchronized (lifecycle) {
            if (opened > 0 && --opened == 0) {
                ScheduledExecutorService stopped = reaper;
                reaper = null;
                if (stopped != null) {
                    stopped.shutdownNow();
                }
                for (Map.Entry<String, Listening<E>> entry : List.copyOf(listening.entrySet())) {
                    stopListening(entry.getKey(), entry.getValue(), "the bridge closed");
                }
            }
        }
        live.close();
    }

    /** Text: the listening's id and the last message's number, or empty. */
    @Override
    public CursorCodec<String> cursors() {
        return CursorCodec.text();
    }

    /** Empty: nothing handed over yet, from any node. */
    @Override
    public String beginning(String partition) {
        return "";
    }

    @Override
    public Page<E, String> read(String partition, String cursor, int max) throws Exception {
        Mark mark = Mark.parse(cursor);
        Listening<E> current = listening.get(partition);
        boolean own = mark != null && current != null && mark.listening().equals(current.id);
        // Either way round, so a node whose clock runs ahead doesn't keep the partition for longer.
        if (mark != null && !own && Math.abs(System.currentTimeMillis() - mark.writtenAt()) < takeoverAfter.toMillis()) {
            // Another node handed over from this partition lately, and reads it: leave it to that node.
            if (current != null) {
                stopListening(partition, current, "another node reads it");
            }
            return Page.empty(cursor);
        }
        while (true) {
            Listening<E> reading = listening(partition, cursor);
            Page<E, String> page = reading.read(cursor, max, waitTime);
            if (page != null) {
                return page;
            }
            // It stopped listening as the read began; listen again.
            listening.remove(partition, reading);
        }
    }

    private Listening<E> listening(String partition, String cursor) throws Exception {
        Listening<E> current = listening.get(partition);
        if (current != null) {
            return current;
        }
        // What arrives from now on came after the cursor was written, so no node handed it over.
        Listening<E> started = new Listening<>(partition, buffer, dropped, cursor);
        started.subscription = live.subscribe(partition, started::deliver);
        current = listening.putIfAbsent(partition, started);
        if (current != null) {
            started.close();
            return current;
        }
        LOGGER.debug("Listening to partition {} of {} as {}", partition, live, started.id);
        return started;
    }

    private void closeIdle() {
        long now = System.nanoTime();
        for (Map.Entry<String, Listening<E>> entry : listening.entrySet()) {
            if (entry.getValue().idleSince(now) > idleTimeout.toNanos()) {
                stopListening(entry.getKey(), entry.getValue(), "it wasn't read for " + idleTimeout);
            }
        }
    }

    private void stopListening(String partition, Listening<E> stopped, String why) {
        if (listening.remove(partition, stopped)) {
            int lost = stopped.close();
            LOGGER.debug("Stopped listening to partition {} of {}, as {}; {} message(s) buffered were dropped", partition, live, why, lost);
        }
    }

    @Override
    public String toString() {
        return "LiveBridge[" + live + "]";
    }

    /** What a cursor says: the listening that wrote it, the last message it handed over, and when. */
    private record Mark(String listening, long number, long writtenAt) {

        static String text(String listening, long number) {
            return listening + ":" + number + ":" + System.currentTimeMillis();
        }

        /** Null for an empty cursor, or one this bridge didn't write. */
        static @Nullable Mark parse(String cursor) {
            String[] parts = cursor.split(":", -1);
            if (parts.length != 3) {
                return null;
            }
            try {
                return new Mark(parts[0], Long.parseLong(parts[1]), Long.parseLong(parts[2]));
            } catch (NumberFormatException e) {
                return null;
            }
        }
    }

    /** One node listening to one partition. */
    private static final class Listening<E> {

        private record Message<E>(long number, E message) {
        }

        final String id = HexFormat.of().toHexDigits(ThreadLocalRandom.current().nextLong());
        private final String partition;
        private final int capacity;
        private final AtomicLong dropped;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition arrived = lock.newCondition();
        private final ArrayDeque<Message<E>> buffered = new ArrayDeque<>();
        private volatile @Nullable AutoCloseable subscription;
        private long received;
        private @Nullable String adopted;
        private long adoptedAt;
        private int reading;
        private long lastRead = System.nanoTime();
        private boolean closed;

        Listening(String partition, int capacity, AtomicLong dropped, String cursor) {
            this.partition = partition;
            this.capacity = capacity;
            this.dropped = dropped;
            this.adopted = cursor;
        }

        void deliver(E message) {
            Objects.requireNonNull(message, "message");
            lock.lock();
            try {
                if (closed) {
                    dropped.incrementAndGet();
                    return;
                }
                buffered.addLast(new Message<>(++received, message));
                if (buffered.size() > capacity) {
                    buffered.removeFirst();
                    if (dropped.incrementAndGet() % 1000 == 1) {
                        LOGGER.warn("Partition {} buffers more than {} messages, so the oldest are dropped; read it more often", partition, capacity);
                    }
                }
                arrived.signalAll();
            } finally {
                lock.unlock();
            }
        }

        /** A page, or null if it stopped listening before the read began. */
        @Nullable Page<E, String> read(String cursor, int max, Duration wait) throws InterruptedException {
            lock.lock();
            try {
                reading++;
                lastRead = System.nanoTime();
                if (closed) {
                    return null;
                }
                long from = from(cursor);
                long deadline = System.nanoTime() + wait.toNanos();
                while (newest() <= from) {
                    long left = deadline - System.nanoTime();
                    if (left <= 0 || closed) {
                        break;
                    }
                    arrived.awaitNanos(left);
                }
                List<E> page = new ArrayList<>();
                long last = from;
                boolean more = false;
                for (Message<E> message : buffered) {
                    if (message.number() <= from) {
                        continue;
                    }
                    if (page.size() >= max) {
                        more = true;
                        break;
                    }
                    page.add(message.message());
                    last = message.number();
                }
                return page.isEmpty() ? Page.empty(cursor) : Page.of(page, Mark.text(id, last), more);
            } finally {
                reading--;
                lastRead = System.nanoTime();
                lock.unlock();
            }
        }

        /**
         * The number after which this read hands over messages. The cursor is this listening's
         * own after a commit, so what it names is dropped. Or it is the one this listening started
         * from or took over, so what arrived since is handed over: no node could have handed that
         * over without changing the cursor, and failing this read's commit. Or it is new to this
         * listening, another node's or empty after a reset, so what was buffered may have been
         * handed over already, and is dropped.
         */
        private long from(String cursor) {
            Mark mark = Mark.parse(cursor);
            if (mark != null && mark.listening().equals(id)) {
                long committed = mark.number();
                for (Message<E> first = buffered.peekFirst(); first != null && first.number() <= committed; first = buffered.peekFirst()) {
                    buffered.removeFirst();
                }
                adopted = null;
                return committed;
            }
            if (!cursor.equals(adopted)) {
                dropped.addAndGet(buffered.size());
                buffered.clear();
                adopted = cursor;
                adoptedAt = received;
            }
            return adoptedAt;
        }

        private long newest() {
            Message<E> newest = buffered.peekLast();
            return newest == null ? 0 : newest.number();
        }

        long idleSince(long now) {
            lock.lock();
            try {
                return reading > 0 ? 0 : now - lastRead;
            } finally {
                lock.unlock();
            }
        }

        /** Stops listening; says how many messages were buffered. */
        int close() {
            int lost;
            lock.lock();
            try {
                closed = true;
                lost = buffered.size();
                dropped.addAndGet(lost);
                buffered.clear();
                arrived.signalAll();
            } finally {
                lock.unlock();
            }
            AutoCloseable handle = subscription;
            if (handle != null) {
                try {
                    handle.close();
                } catch (Exception e) {
                    LOGGER.warn("Closing the listening to partition {} failed", partition, e);
                }
            }
            return lost;
        }
    }

    /**
     * Sets up a {@link LiveBridge}.
     *
     * @param <E> what a message is
     */
    public static final class Builder<E> {

        private final LiveSource<E> live;
        private int buffer = DEFAULT_BUFFER;
        private Duration waitTime = Duration.ofSeconds(1);
        private Duration takeoverAfter = Duration.ofSeconds(10);
        private Duration idleTimeout = Duration.ofMinutes(5);

        private Builder(LiveSource<E> live) {
            this.live = Objects.requireNonNull(live, "live");
        }

        /** How many messages a partition keeps between reads; past that the oldest are dropped. {@value #DEFAULT_BUFFER} unless set. */
        public Builder<E> buffer(int messages) {
            if (messages < 1) {
                throw new IllegalArgumentException("A buffer holds at least one message, not " + messages);
            }
            this.buffer = messages;
            return this;
        }

        /** How long a read waits for a message when none is buffered. One second unless set. */
        public Builder<E> waitTime(Duration waitTime) {
            if (Objects.requireNonNull(waitTime, "waitTime").isNegative()) {
                throw new IllegalArgumentException("A wait time can't be negative, not " + waitTime);
            }
            this.waitTime = waitTime;
            return this;
        }

        /**
         * How long a partition's cursor must be still before a node other than the one that wrote
         * it takes the partition over: how long a partition goes unread after its node stops.
         * Longer than the feed's poll interval and the wait time; 10 seconds unless set.
         */
        public Builder<E> takeoverAfter(Duration time) {
            if (!Objects.requireNonNull(time, "time").isPositive()) {
                throw new IllegalArgumentException("A takeover time must be positive, not " + time);
            }
            this.takeoverAfter = time;
            return this;
        }

        /**
         * How long a node listens to a partition it hasn't read before it stops; no shorter than
         * the takeover time, so a node keeps listening while polls land on other nodes for a
         * while. Five minutes unless set.
         */
        public Builder<E> idleTimeout(Duration timeout) {
            if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
                throw new IllegalArgumentException("An idle timeout must be positive, not " + timeout);
            }
            this.idleTimeout = timeout;
            return this;
        }

        /** The bridge. */
        public LiveBridge<E> build() {
            if (takeoverAfter.compareTo(waitTime) <= 0) {
                throw new IllegalArgumentException("The takeover time, " + takeoverAfter + ", must be longer than the wait time, " + waitTime);
            }
            if (idleTimeout.compareTo(takeoverAfter) < 0) {
                throw new IllegalArgumentException("The idle timeout, " + idleTimeout + ", can't be shorter than the takeover time, " + takeoverAfter);
            }
            return new LiveBridge<>(this);
        }
    }
}
