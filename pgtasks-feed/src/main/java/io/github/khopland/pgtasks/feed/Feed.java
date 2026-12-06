package io.github.khopland.pgtasks.feed;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.regex.Pattern;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.feed.source.AckSource;
import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.source.FeedSource;

import org.jspecify.annotations.Nullable;

/**
 * A feed to read, declared to {@link Feeds}: where it is read from, and what tasks its entries
 * become.
 *
 * <pre>{@code
 * Feed<OrderEvent, Long> orders = Feed.builder("orders", new OrderEventSource(client))
 *     .into(ORDER_EVENTS, event -> Creation.of(event.orderId(), event).withDedupKey(event.id()))
 *     .pageSize(200)
 *     .pollInterval(Duration.ofSeconds(2))
 *     .build();
 * }</pre>
 *
 * <p>Each feed is read through a topic of its own, {@code feed.<name>}, with one task per
 * partition; only nodes that declare the feed register that topic, so only they read it. Its
 * settings take overrides like any topic's: {@code topics.feed.orders.feed.page-size},
 * {@code topics.feed.orders.concurrency}.
 *
 * @param <E> an entry of the feed
 * @param <C> the source's cursor, or an {@link AckSource}'s receipt
 */
public final class Feed<E, C> {

    /** Maximum length of a feed's name. */
    public static final int MAX_NAME_LENGTH = 64;
    /** Maximum length of a partition's name. */
    public static final int MAX_PARTITION_LENGTH = 120;
    /** How many entries a read asks for unless set. */
    public static final int DEFAULT_PAGE_SIZE = 100;
    /** How long a partition with nothing new waits before it is read again, unless set. */
    public static final Duration DEFAULT_POLL_INTERVAL = Duration.ofSeconds(5);

    private static final Pattern NAME = Pattern.compile("[a-z0-9][a-z0-9_-]{0," + (MAX_NAME_LENGTH - 1) + "}");

    private final String name;
    private final FeedSource source;
    private final Routing<E> routing;
    private final List<TopicRef<?>> targets;
    private final int pageSize;
    private final Duration pollInterval;
    private final TopicRef<String> topic;

    private Feed(Builder<E, C> builder, Routing<E> routing) {
        this.name = builder.name;
        this.source = builder.source;
        this.routing = routing;
        this.targets = List.copyOf(builder.targets);
        this.pageSize = builder.pageSize;
        this.pollInterval = builder.pollInterval;
        this.topic = TopicRef.of("feed." + name, String.class);
    }

    /**
     * Starts declaring a feed whose position pgtasks keeps.
     *
     * @param name   what the feed is known by, for good: its cursors are stored under it. Lowercase
     *               letters, digits, {@code -} and {@code _}, at most {@value #MAX_NAME_LENGTH}
     * @param source what it is read from
     */
    public static <E, C> Builder<E, C> builder(String name, CursorSource<E, C> source) {
        return new Builder<>(name, source);
    }

    /**
     * Starts declaring a feed whose position its broker keeps, such as an SQS queue: what is
     * received is acknowledged once its tasks have committed. It can be paused, but not moved.
     *
     * @param name   what the feed is known by, for good; as for {@link #builder(String, CursorSource)}
     * @param source what it is received from
     */
    public static <E, R> Builder<E, R> builder(String name, AckSource<E, R> source) {
        return new Builder<>(name, source);
    }

    /** The feed's name. */
    public String name() {
        return name;
    }

    /** What it is read from: a {@link CursorSource} or an {@link AckSource}. */
    public FeedSource source() {
        return source;
    }

    /** Whether its broker keeps its position: an {@link AckSource}. */
    public boolean acknowledged() {
        return source instanceof AckSource<?, ?>;
    }

    @SuppressWarnings("unchecked")
    CursorSource<E, C> cursorSource() {
        if (source instanceof CursorSource<?, ?> cursors) {
            return (CursorSource<E, C>) cursors;
        }
        throw new UnsupportedOperationException("Feed " + name + " is received from an AckSource: its broker keeps its position, "
            + "so it can't be moved or replayed");
    }

    @SuppressWarnings("unchecked")
    AckSource<E, C> ackSource() {
        return (AckSource<E, C>) source;
    }

    /** The topic its partitions are read through, {@code feed.<name>}, with one task per partition. */
    public TopicRef<String> topic() {
        return topic;
    }

    /** The topics its entries are pushed to. */
    public List<TopicRef<?>> targets() {
        return targets;
    }

    /** How many entries a read asks for, unless the topic's {@link Feeds#PAGE_SIZE} is overridden. */
    public int pageSize() {
        return pageSize;
    }

    /** How long a partition with nothing new waits, unless the topic's {@link Feeds#POLL_INTERVAL} is overridden. */
    public Duration pollInterval() {
        return pollInterval;
    }

    Routing<E> routing() {
        return routing;
    }

    @Override
    public String toString() {
        return "Feed[" + name + " into " + targets.stream().map(TopicRef::name).toList() + "]";
    }

    static void checkPartition(String partition) {
        Objects.requireNonNull(partition, "partition");
        if (partition.isBlank() || partition.length() > MAX_PARTITION_LENGTH) {
            throw new IllegalArgumentException("A partition is named by 1 to " + MAX_PARTITION_LENGTH + " characters, not '" + partition + "'");
        }
        if (partition.startsWith(Feeds.LANE)) {
            throw new IllegalArgumentException("A partition's name can't start with '" + Feeds.LANE + "', which replays use: '" + partition + "'");
        }
    }

    /**
     * Declares a feed: {@link #into} for one topic, or {@link #routing} for any number.
     *
     * @param <E> an entry
     * @param <C> the cursor
     */
    public static final class Builder<E, C> {

        private final String name;
        private final FeedSource source;
        private final List<TopicRef<?>> targets = new ArrayList<>();
        private @Nullable Routing<E> routing;
        private int pageSize = DEFAULT_PAGE_SIZE;
        private Duration pollInterval = DEFAULT_POLL_INTERVAL;

        private Builder(String name, FeedSource source) {
            this.name = Objects.requireNonNull(name, "name");
            this.source = Objects.requireNonNull(source, "source");
            if (!NAME.matcher(name).matches()) {
                throw new IllegalArgumentException("A feed's name is lowercase letters, digits, '-' and '_', at most " + MAX_NAME_LENGTH
                    + " characters, starting with a letter or digit, not '" + name + "'");
            }
        }

        /** Each entry becomes the task {@code mapper} makes, appended to {@code topic}, or none if it returns null. */
        public <P> Builder<E, C> into(TopicRef<P> topic, Function<E, @Nullable Creation<P>> mapper) {
            return into(topic, Insertion.APPEND, mapper);
        }

        /** Each entry becomes the task {@code mapper} makes, pushed to {@code topic} with {@code insertion}, or none if it returns null. */
        public <P> Builder<E, C> into(TopicRef<P> topic, Insertion insertion, Function<E, @Nullable Creation<P>> mapper) {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(insertion, "insertion");
            Objects.requireNonNull(mapper, "mapper");
            return routing((entry, out) -> {
                Creation<P> creation = mapper.apply(entry);
                if (creation != null) {
                    out.push(topic, insertion, creation);
                }
            }, topic);
        }

        /** Each entry becomes whatever tasks {@code routing} pushes, in the topics named here. */
        public Builder<E, C> routing(Routing<E> routing, TopicRef<?>... targets) {
            if (this.routing != null) {
                throw new IllegalStateException("Feed " + name + " already has a routing: give one into(...) or routing(...)");
            }
            this.routing = Objects.requireNonNull(routing, "routing");
            for (TopicRef<?> target : targets) {
                this.targets.add(Objects.requireNonNull(target, "target"));
            }
            return this;
        }

        /** How many entries a read asks for. */
        public Builder<E, C> pageSize(int entries) {
            if (entries < 1) {
                throw new IllegalArgumentException("A page is at least one entry, not " + entries);
            }
            this.pageSize = entries;
            return this;
        }

        /** How long a partition with nothing new waits before it is read again. */
        public Builder<E, C> pollInterval(Duration interval) {
            if (!Objects.requireNonNull(interval, "interval").isPositive()) {
                throw new IllegalArgumentException("The poll interval must be positive, not " + interval);
            }
            this.pollInterval = interval;
            return this;
        }

        /** The feed. */
        public Feed<E, C> build() {
            if (routing == null) {
                throw new IllegalStateException("Feed " + name + " needs into(...) or routing(...): what its entries become");
            }
            return new Feed<>(this, routing);
        }
    }
}
