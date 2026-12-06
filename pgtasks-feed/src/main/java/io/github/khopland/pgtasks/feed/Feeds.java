package io.github.khopland.pgtasks.feed;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

import io.github.khopland.pgtasks.BatchHandler;
import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.Work;
import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.engine.Retry;
import io.github.khopland.pgtasks.engine.TaskObserver;
import io.github.khopland.pgtasks.engine.TaskRegistry;
import io.github.khopland.pgtasks.engine.extension.BatchListener;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.HousekeepingJob;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.engine.extension.SettingKey;
import io.github.khopland.pgtasks.feed.source.Bounded;
import io.github.khopland.pgtasks.feed.source.CursorCodec;
import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.source.Delivery;
import io.github.khopland.pgtasks.feed.source.FeedSource;
import io.github.khopland.pgtasks.feed.source.Lag;
import io.github.khopland.pgtasks.feed.source.Page;
import io.github.khopland.pgtasks.feed.source.SeeksToLatest;
import io.github.khopland.pgtasks.feed.source.TimeSeekable;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads feeds across the cluster: each partition of a feed is read by one node at a time, and its
 * cursor moves in the transaction that pushes the tasks made from what was read. If that commit
 * fails, neither moved, and the page is read again.
 *
 * <pre>{@code
 * TaskEngine.builder()
 *     .configure(new OrderTasks())                     // handles ORDER_EVENTS
 *     .extension(Feeds.of(Feed.builder("orders", new OrderEventSource(client))
 *         .into(ORDER_EVENTS, event -> Creation.of(event.orderId(), event))
 *         .build()))
 *     .build();
 * }</pre>
 *
 * <p>Each feed is read through a topic of its own, {@code feed.<name>}, holding one poll task per
 * partition, so the engine's claiming spreads the partitions over the nodes, its ordering keeps a
 * partition to one reader, and its retries, metrics and dashboard cover the reading. A node that
 * hangs while it reads loses the partition when its claim goes stale, and what it read then is
 * never committed. Only nodes that declare a feed register its topic and read it.
 *
 * <p>A read that finds nothing waits for the poll interval, writing nothing. A read that fails is
 * retried with backoff from a second up to five minutes, for as long as it takes. Operators can
 * {@linkplain #pause(String) pause} a feed or one partition, {@linkplain #seek(String, String, String) seek}
 * to a cursor, reset to the beginning or the latest entry, and read again at once, here or in the
 * {@code feeds} view of the starter's endpoint and dashboard.
 */
public final class Feeds implements Extension {

    /**
     * How many entries a read asks for: a per-topic setting of each feed's topic, set by
     * {@link Feed.Builder#pageSize} and overridden as {@code topics.feed.<name>.feed.page-size}.
     */
    public static final SettingKey<Integer> PAGE_SIZE = SettingKey.of("feed.page-size", Integer.class, Feed.DEFAULT_PAGE_SIZE, Integer::valueOf)
        .checking(entries -> {
            if (entries < 1) {
                throw new IllegalArgumentException("must be at least 1, not " + entries);
            }
        });

    /**
     * How long a partition with nothing new waits before it is read again: a per-topic setting of
     * each feed's topic, set by {@link Feed.Builder#pollInterval} and overridden as
     * {@code topics.feed.<name>.feed.poll-interval}.
     */
    public static final SettingKey<Duration> POLL_INTERVAL = SettingKey.duration("feed.poll-interval", Feed.DEFAULT_POLL_INTERVAL)
        .checking(Feeds::positive);

    /**
     * How often each node makes sure every partition of its feeds has a poll task, and picks up
     * partitions a source added. An engine-wide setting, overridden as {@code extensions.feeds.keeper-interval}.
     */
    public static final SettingKey<Duration> KEEPER_INTERVAL = SettingKey.duration("feeds.keeper-interval", Duration.ofMinutes(1))
        .checking(Feeds::positive);

    /** The header a replayed entry's tasks carry, with the replay's id. */
    public static final String REPLAY_HEADER = "pgtasks-feed-replay";
    /** How a replay's poll task's identifier starts, followed by the replay's id; no partition's name starts so. */
    static final String LANE = "~replay/";

    /** The job that seeds the poll tasks, on every node: seeding twice pushes nothing the second time. */
    static final String KEEPER = "keeper";
    /** How a read that fails is retried: forever, and a page thrown away for a changed partition doesn't count. */
    static final Retry RETRY = Retry.exponential(Duration.ofSeconds(1), Duration.ofMinutes(5)).forever().notCounting(FeedChanged.class);
    /** How many partitions of a feed a node reads at once, unless overridden. */
    static final int CONCURRENCY = 4;
    private static final int STATUS_LIMIT = 10_000;

    private static final Logger LOGGER = LoggerFactory.getLogger(Feeds.class);

    private final Map<String, Feed<?, ?>> feeds;
    private final Map<String, Feed<?, ?>> byTopic;
    /** One per running engine this is installed in: one instance may outlive many engines, as in tests. */
    private final List<Runner> runners = new CopyOnWriteArrayList<>();

    private Feeds(Map<String, Feed<?, ?>> feeds) {
        this.feeds = feeds;
        Map<String, Feed<?, ?>> topics = new LinkedHashMap<>();
        feeds.values().forEach(feed -> topics.put(feed.topic().name(), feed));
        this.byTopic = Map.copyOf(topics);
    }

    /** The extension, reading these feeds; see {@link #of(Collection)}. */
    public static Feeds of(Feed<?, ?>... feeds) {
        return of(List.of(feeds));
    }

    /**
     * The extension, reading these feeds on every node it is installed on.
     *
     * @throws IllegalArgumentException if two feeds have the same name
     */
    public static Feeds of(Collection<? extends Feed<?, ?>> feeds) {
        Map<String, Feed<?, ?>> byName = new LinkedHashMap<>();
        for (Feed<?, ?> feed : feeds) {
            Objects.requireNonNull(feed, "feed");
            if (byName.putIfAbsent(feed.name(), feed) != null) {
                throw new IllegalArgumentException("Two feeds are named '" + feed.name() + "'");
            }
        }
        return new Feeds(Collections.unmodifiableMap(byName));
    }

    /** The feeds this node declares. */
    public List<Feed<?, ?>> feeds() {
        return List.copyOf(feeds.values());
    }

    /** The feed this node declares by that name. */
    public Optional<Feed<?, ?>> feed(String name) {
        return Optional.ofNullable(feeds.get(name));
    }

    @Override
    public String name() {
        return "feeds";
    }

    @Override
    public List<SettingKey<?>> settings() {
        return List.of(PAGE_SIZE, POLL_INTERVAL);
    }

    @Override
    public List<SettingKey<?>> engineSettings() {
        return List.of(KEEPER_INTERVAL);
    }

    /** Registers each feed's topic, with a handler that reads one page of a partition per task. */
    @Override
    public void topics(TaskRegistry tasks, Supplier<ExtensionContext> context) {
        for (Feed<?, ?> feed : feeds.values()) {
            register(tasks, feed, context);
        }
    }

    private static <E, C> void register(TaskRegistry tasks, Feed<E, C> feed, Supplier<ExtensionContext> context) {
        AckResource<E, C> acks = new AckResource<>(feed);
        BatchHandler<String> handler = feed.acknowledged()
            ? batch -> {
                ExtensionContext installed = context.get();
                AckResource.Acks<E, C> received = batch.resource(acks);
                return batch.decide(work -> receive(installed, feed, work, received));
            }
            : batch -> {
                ExtensionContext installed = context.get();
                return batch.decide(work -> work.identifier().startsWith(LANE) ? replayPoll(installed, feed, work) : poll(installed, feed, work));
            };
        tasks.topic(feed.topic(), handler, options -> {
            if (feed.acknowledged()) {
                options.resources(acks);
            }
            options
            .batchSize(1)
            .concurrency(CONCURRENCY)
            .ordering(Ordering.SINGULAR_BY_IDENTIFIER)
            .retry(RETRY)
            .set(PAGE_SIZE, feed.pageSize())
            .set(POLL_INTERVAL, feed.pollInterval());
        });
        if (!feed.targets().isEmpty()) {
            tasks.pushesTo(feed.targets().toArray(TopicRef<?>[]::new));
        }
    }

    /**
     * Reads one page of a partition. With entries, it pushes their tasks and the partition's next
     * poll, and succeeds with the cursor to move to, which the completion hook writes in the same
     * transaction; with nothing new, it waits for the poll interval and writes nothing.
     */
    private static <E, C> Decision poll(ExtensionContext context, Feed<E, C> feed, Work<String> work) throws Exception {
        String partition = work.identifier();
        FeedState.Read state = context.transact("Reading the cursor of partition " + partition + " of feed " + feed.name(),
            transaction -> FeedState.read(context.data(), transaction, feed.name(), partition));
        if (state.paused()) {
            return Decision.suspended();
        }
        if (state.feedPaused()) {
            // Its topic is paused too, so this waits until the feed is resumed, which runs it at once.
            return Decision.later(context.topicSetting(feed.topic(), POLL_INTERVAL).orElse(feed.pollInterval()));
        }
        CursorSource<E, C> source = feed.cursorSource();
        CursorCodec<C> codec = source.cursors();
        C cursor = state.cursor() == null ? source.beginning(partition) : codec.decode(state.cursor());
        String from = codec.encode(cursor);
        int max = context.topicSetting(feed.topic(), PAGE_SIZE).orElse(feed.pageSize());
        Duration interval = context.topicSetting(feed.topic(), POLL_INTERVAL).orElse(feed.pollInterval());

        Page<E, C> page = Objects.requireNonNull(source.read(partition, cursor, max), "page");
        String next = codec.encode(page.next());
        if (page.entries().isEmpty() && next.equals(from)) {
            return Decision.later(interval);
        }
        Routing.Out out = stagedOn(work, null);
        for (E entry : page.entries()) {
            feed.routing().route(entry, out);
        }
        Creation<String> successor = pollTask(partition);
        work.push(feed.topic(), Insertion.APPEND, page.hasMore() ? successor : successor.withDelay(interval));
        return Decision.success(FeedState.output(state.version(), next));
    }

    /** What an acknowledged feed's poll succeeds with; the completion hook checks the lane isn't paused. */
    static final String RECEIVED = "received";

    /**
     * Receives one batch of messages on a lane of an acknowledged feed: pushes their tasks and the
     * lane's next poll, and holds their receipts, which are acknowledged once that commits and
     * given back if it doesn't. With nothing received, it waits for the poll interval.
     */
    private static <E, R> Decision receive(ExtensionContext context, Feed<E, R> feed, Work<String> work, AckResource.Acks<E, R> acks)
        throws Exception {
        String lane = work.identifier();
        FeedState.Read state = context.transact("Reading lane " + lane + " of feed " + feed.name(),
            transaction -> FeedState.read(context.data(), transaction, feed.name(), lane));
        if (state.paused()) {
            return Decision.suspended();
        }
        Duration interval = context.topicSetting(feed.topic(), POLL_INTERVAL).orElse(feed.pollInterval());
        if (state.feedPaused()) {
            return Decision.later(interval);
        }
        int max = context.topicSetting(feed.topic(), PAGE_SIZE).orElse(feed.pageSize());
        List<Delivery<E, R>> received = Objects.requireNonNull(feed.ackSource().receive(lane, max), "received");
        if (received.isEmpty()) {
            return Decision.later(interval);
        }
        acks.hold(work.id(), lane, received.stream().map(Delivery::receipt).toList());
        Routing.Out out = stagedOn(work, null);
        for (Delivery<E, R> delivery : received) {
            feed.routing().route(delivery.entry(), out);
        }
        work.push(feed.topic(), Insertion.APPEND, pollTask(lane));
        return Decision.success(RECEIVED);
    }

    /**
     * Where a poll's entries go: staged on its task, so they commit with its completion and the
     * cursor it moves. A replay's carry the {@value #REPLAY_HEADER} header with its id.
     */
    private static Routing.Out stagedOn(Work<String> work, @Nullable String replay) {
        return new Routing.Out() {
            @Override
            public <P> void push(TopicRef<P> topic, Insertion insertion, Creation<P> creation) {
                work.push(topic, insertion, replay == null ? creation : creation.withHeader(REPLAY_HEADER, replay));
            }
        };
    }

    /** A partition's poll task: at most one unfinished per partition, by its dedup key. */
    static Creation<String> pollTask(String partition) {
        return Creation.of(partition, partition).withDedupKey("poll:" + partition);
    }

    /** A replay's poll task: at most one unfinished per replay. */
    static Creation<String> laneTask(String id) {
        return Creation.of(LANE + id, id).withDedupKey("poll:" + LANE + id);
    }

    /**
     * Reads one page of a replay: the entries of its partition after its cursor that end no later
     * than its end, pushed with the {@value #REPLAY_HEADER} header. It succeeds with where it got
     * to, which the completion hook writes, and whether it reached its end, which deletes it.
     */
    private static <E, C> Decision replayPoll(ExtensionContext context, Feed<E, C> feed, Work<String> work) throws Exception {
        String id = work.identifier().substring(LANE.length());
        record Read(FeedState.@Nullable Replay replay, boolean feedPaused) {
        }
        Read read = context.transact("Reading replay " + id + " of feed " + feed.name(), transaction -> new Read(
            FeedState.replay(context.data(), transaction, feed.name(), id).orElse(null), FeedState.feedPaused(context.data(), transaction, feed.name())));
        FeedState.Replay replay = read.replay();
        if (replay == null) {
            return Decision.filtered("Replay " + id + " ended or was cancelled");
        }
        Duration interval = context.topicSetting(feed.topic(), POLL_INTERVAL).orElse(feed.pollInterval());
        if (read.feedPaused()) {
            return Decision.later(interval);
        }
        Bounded<E, C> bounded = bounded(feed);
        CursorCodec<C> codec = feed.cursorSource().cursors();
        String partition = replay.partition();
        C to = codec.decode(replay.to());
        C next = codec.decode(replay.cursor());
        List<E> entries = new ArrayList<>();
        boolean done = bounded.compare(partition, next, to) >= 0;
        boolean more = false;
        if (!done) {
            int max = context.topicSetting(feed.topic(), PAGE_SIZE).orElse(feed.pageSize());
            Page<E, C> page = Objects.requireNonNull(feed.cursorSource().read(partition, next, max), "page");
            boolean cut = false;
            for (E entry : page.entries()) {
                C after = bounded.after(partition, entry);
                if (bounded.compare(partition, after, to) > 0) {
                    cut = true;
                    break;
                }
                entries.add(entry);
                next = after;
            }
            if (!cut && page.entries().isEmpty()) {
                next = page.next();
            }
            if (bounded.compare(partition, next, to) > 0) {
                next = to;
            }
            done = cut || bounded.compare(partition, next, to) >= 0;
            more = page.hasMore();
        }
        String nextText = codec.encode(next);
        if (entries.isEmpty() && !done && nextText.equals(replay.cursor())) {
            return Decision.later(interval);
        }
        Routing.Out out = stagedOn(work, id);
        for (E entry : entries) {
            feed.routing().route(entry, out);
        }
        if (!done) {
            work.push(feed.topic(), Insertion.APPEND, more ? laneTask(id) : laneTask(id).withDelay(interval));
        }
        return Decision.success(FeedState.replayOutput(replay.version(), done, nextText));
    }

    @SuppressWarnings("unchecked")
    private static <E, C> Bounded<E, C> bounded(Feed<E, C> feed) {
        feed.cursorSource();
        if (!(feed.source() instanceof Bounded<?, ?> bounded)) {
            throw new UnsupportedOperationException("The source of feed " + feed.name() + " can't be replayed: it isn't Bounded");
        }
        return (Bounded<E, C>) bounded;
    }

    @SuppressWarnings("unchecked")
    private static <C> TimeSeekable<C> timed(Feed<?, C> feed) {
        feed.cursorSource();
        if (!(feed.source() instanceof TimeSeekable<?> timed)) {
            throw new UnsupportedOperationException("The source of feed " + feed.name() + " can't find a time: it isn't TimeSeekable");
        }
        return (TimeSeekable<C>) timed;
    }

    @Override
    public void install(ExtensionContext context) {
        Runner runner = new Runner(context);
        context.completionHook(completing -> {
            Feed<?, ?> feed = byTopic.get(completing.topic().name());
            if (feed == null) {
                return;
            }
            for (BatchListener.Completed task : completing.tasks()) {
                String output = task.output();
                if (task.identifier().startsWith(LANE)) {
                    if (task.result() == TaskObserver.Result.SUCCEEDED && output != null) {
                        String id = task.identifier().substring(LANE.length());
                        Optional<FeedState.Replay> ended = FeedState.advanceReplay(context.data(), completing.transaction(), feed.name(), id, output);
                        if (ended.isPresent()) {
                            FeedState.audit(context.data(), completing.transaction(), feed.name(), context.clock().instant(), "replay finished",
                                ended.get().partition(), id);
                        }
                    }
                } else if (feed.acknowledged()) {
                    if (task.result() == TaskObserver.Result.SUCCEEDED) {
                        FeedState.checkRunning(context.data(), completing.transaction(), feed.name(), task.identifier());
                    } else if (task.result() == TaskObserver.Result.SUSPENDED) {
                        FeedState.holdPause(context.data(), completing.transaction(), feed.name(), task.identifier());
                    }
                } else if (task.result() == TaskObserver.Result.SUCCEEDED && output != null) {
                    FeedState.advance(context.data(), completing.transaction(), feed.name(), task.identifier(), output);
                } else if (task.result() == TaskObserver.Result.SUSPENDED) {
                    FeedState.holdPause(context.data(), completing.transaction(), feed.name(), task.identifier());
                }
            }
        });
        context.onStart(() -> {
            runner.open();
            runner.seed();
            runners.add(runner);
        });
        context.onStop(() -> {
            runners.remove(runner);
            runner.close();
        });
        if (!feeds.isEmpty()) {
            context.job(HousekeepingJob.everyNode(KEEPER, context.setting(KEEPER_INTERVAL), runner::seed));
        }
        context.operatorView(runner.view());
        context.operatorView(new FeedsView.Replays(this));
        context.operatorView(new FeedsView.History(this));
    }

    /**
     * Every partition of the feeds this node declares, with its cursor, whether it is paused, and
     * what its poll is doing.
     *
     * @throws IllegalStateException unless this is installed in a running engine
     */
    public List<PartitionStatus> status() {
        return installed().status();
    }

    /** The partitions of one feed; see {@link #status()}. */
    public List<PartitionStatus> status(String feed) {
        return installed().status(declared(feed));
    }

    /**
     * Pauses a whole feed: once this returns, no page of it commits until it is
     * {@linkplain #resume(String) resumed}, and its topic is paused, so no node reads it.
     *
     * @return false if it was paused already
     */
    public boolean pause(String feed) {
        return installed().pause(declared(feed));
    }

    /**
     * Resumes a feed paused with {@link #pause(String)}, and reads it at once; the pauses of its
     * partitions stay.
     *
     * @return false if it wasn't paused
     */
    public boolean resume(String feed) {
        return installed().resume(declared(feed));
    }

    /**
     * Pauses one partition: once this returns, no page of it commits until it is
     * {@linkplain #resume(String, String) resumed}; a page being read is thrown away.
     */
    public void pause(String feed, String partition) {
        installed().pause(declared(feed), checked(partition));
    }

    /** Resumes a partition paused with {@link #pause(String, String)}, and reads it at once. */
    public void resume(String feed, String partition) {
        installed().resume(declared(feed), checked(partition));
    }

    /**
     * Moves a partition's cursor, forwards to skip entries or backwards to read them again, and
     * reads from there at once (unless it is paused). A page being read as it moves is thrown away.
     * The cursor is text as the source's {@link CursorCodec} writes it.
     *
     * @throws IllegalArgumentException if the source's codec can't read the cursor
     */
    public void seek(String feed, String partition, String cursor) {
        Feed<?, ?> declared = declared(feed);
        installed().seek(declared, checked(partition), recoded(declared.cursorSource().cursors(), cursor));
    }

    /** Moves a partition's cursor to this one; see {@link #seek(String, String, String)}. */
    public <C> void seek(Feed<?, C> feed, String partition, C cursor) {
        Feed<?, ?> declared = declared(feed.name());
        if (declared != feed) {
            throw new IllegalArgumentException("This node declares another feed named " + feed.name());
        }
        installed().seek(feed, checked(partition), feed.cursorSource().cursors().encode(cursor));
    }

    /** Moves a partition's cursor to its source's {@linkplain CursorSource#beginning beginning}, to read it all again. */
    public void resetToBeginning(String feed, String partition) {
        installed().resetToBeginning(declared(feed), checked(partition));
    }

    /**
     * Moves a partition's cursor past everything its source has now, to read only what comes after.
     *
     * @throws UnsupportedOperationException if the source isn't {@link SeeksToLatest}
     */
    public void resetToLatest(String feed, String partition) {
        installed().resetToLatest(declared(feed), checked(partition));
    }

    /** Reads every partition of the feed now rather than after its poll interval. */
    public void pollNow(String feed) {
        installed().context.admin().runNow(declared(feed).topic().name(), TaskQuery.ALL);
    }

    /**
     * Moves a partition's cursor to a point in time: entries from then on are read (again); see
     * {@link #seek(String, String, String)}.
     *
     * @throws UnsupportedOperationException if the source isn't {@link TimeSeekable}
     */
    public void seekToTime(String feed, String partition, Instant time) {
        installed().seekToTime(declared(feed), checked(partition), Objects.requireNonNull(time, "time"));
    }

    /**
     * Moves the cursor of every partition of a feed to a point in time, together: entries from then
     * on are read (again) in each partition, and no partition goes on reading past its old cursor
     * while others are moved. The cursors are found first and written in one transaction, so either
     * every partition moves or none does; see {@link #seek(String, String, String)}.
     *
     * @throws UnsupportedOperationException if the source isn't {@link TimeSeekable}
     * @throws IllegalStateException         if the source can't list its partitions or find the time in one
     */
    public void seekToTime(String feed, Instant time) {
        installed().seekToTime(declared(feed), Objects.requireNonNull(time, "time"));
    }

    /**
     * Reads a part of a partition again, from cursor {@code from} up to {@code to}, while the
     * partition goes on being read as before: the replayed entries' tasks are pushed again, with
     * the {@value #REPLAY_HEADER} header naming the replay, and the partition's own cursor stays
     * where it is. A replay is read like a partition, by one node at a time, its cursor moved with
     * its pushes; it ends at its end, or when {@linkplain #cancelReplay cancelled}.
     *
     * @return the replay's id
     * @throws UnsupportedOperationException if the source isn't {@link Bounded}
     * @throws IllegalArgumentException      if a cursor isn't one the source can read, or {@code to} comes before {@code from}
     */
    public String replay(String feed, String partition, String from, String to) {
        return installed().replay(declared(feed), checked(partition), from, to);
    }

    /** Replays a part of a partition between these cursors; see {@link #replay(String, String, String, String)}. */
    public <C> String replay(Feed<?, C> feed, String partition, C from, C to) {
        if (declared(feed.name()) != feed) {
            throw new IllegalArgumentException("This node declares another feed named " + feed.name());
        }
        CursorCodec<C> codec = feed.cursorSource().cursors();
        return installed().replay(feed, checked(partition), codec.encode(from), codec.encode(to));
    }

    /**
     * Replays the entries of a partition between two points in time, {@code from} included and
     * {@code to} not; see {@link #replay(String, String, String, String)}.
     *
     * @throws UnsupportedOperationException if the source isn't both {@link Bounded} and {@link TimeSeekable}
     */
    public String replay(String feed, String partition, Instant from, Instant to) {
        return installed().replayTimes(declared(feed), checked(partition), Objects.requireNonNull(from, "from"), Objects.requireNonNull(to, "to"));
    }

    /** The replays of a feed that haven't ended. */
    public List<ReplayStatus> replays(String feed) {
        return installed().replays(declared(feed));
    }

    /**
     * Stops a replay: no more of it is read, and a page being read is thrown away.
     *
     * @return false if there was no such replay, or it had ended
     */
    public boolean cancelReplay(String feed, String id) {
        return installed().cancelReplay(declared(feed), Objects.requireNonNull(id, "id"));
    }

    /** What operators did to a feed in the last 30 days, and the replays that finished, the latest first. */
    public List<FeedAction> history(String feed) {
        return installed().history(declared(feed));
    }

    private Feed<?, ?> declared(String feed) {
        Feed<?, ?> declared = feeds.get(Objects.requireNonNull(feed, "feed"));
        if (declared == null) {
            throw new IllegalArgumentException("This node declares no feed named '" + feed + "', only " + feeds.keySet());
        }
        return declared;
    }

    private static String checked(String partition) {
        Feed.checkPartition(partition);
        return partition;
    }

    private static <C> String recoded(CursorCodec<C> codec, String cursor) {
        return codec.encode(codec.decode(Objects.requireNonNull(cursor, "cursor")));
    }

    private Runner installed() {
        return runners.stream().findFirst().orElseThrow(() -> new IllegalStateException("Feeds isn't installed in a running engine"));
    }

    private static void positive(Duration duration) {
        if (!duration.isPositive()) {
            throw new IllegalArgumentException("must be positive, not " + duration);
        }
    }

    @Override
    public String toString() {
        return "Feeds" + feeds.values();
    }

    /** What the extension does in one engine. */
    private final class Runner {

        private final ExtensionContext context;
        private final List<FeedSource> opened = new ArrayList<>();

        Runner(ExtensionContext context) {
            this.context = context;
        }

        /**
         * Opens every feed's source. If one can't be opened, those opened before it are closed: the
         * start fails, and the engine runs no stop action for an extension whose start failed.
         */
        void open() throws Exception {
            try {
                for (Feed<?, ?> feed : feeds.values()) {
                    feed.source().open();
                    opened.add(feed.source());
                }
            } catch (Exception | Error e) {
                close();
                throw e;
            }
        }

        void close() {
            for (FeedSource source : opened.reversed()) {
                try {
                    source.close();
                } catch (Exception e) {
                    LOGGER.warn("Closing feed source {} failed", source, e);
                }
            }
            opened.clear();
        }

        /**
         * Makes sure every partition of every feed has a poll task: one per partition at most, by
         * its dedup key, so every node can do it as often as it likes. A feed whose partitions
         * can't be listed is skipped until the next run.
         */
        void seed() {
            for (Feed<?, ?> feed : feeds.values()) {
                try {
                    List<String> partitions = List.copyOf(new LinkedHashSet<>(feed.source().partitions()));
                    partitions.forEach(Feed::checkPartition);
                    context.transact("Seeding the poll tasks of feed " + feed.name(), transaction -> {
                        List<Creation<String>> polls = new ArrayList<>(partitions.stream().map(Feeds::pollTask).toList());
                        FeedState.replays(context.data(), transaction, feed.name()).forEach(replay -> polls.add(laneTask(replay.id())));
                        if (!polls.isEmpty()) {
                            context.tasks(transaction).push(feed.topic(), Insertion.APPEND, polls);
                        }
                        return null;
                    });
                } catch (Exception e) {
                    LOGGER.warn("Could not seed the partitions of feed {}; tried again in {}", feed.name(), context.setting(KEEPER_INTERVAL), e);
                }
            }
        }

        List<PartitionStatus> status() {
            List<PartitionStatus> all = new ArrayList<>();
            feeds.values().forEach(feed -> all.addAll(status(feed)));
            return all;
        }

        List<PartitionStatus> status(Feed<?, ?> feed) {
            Map<String, FeedState.Stored> stored = context.transact("Reading feed " + feed.name(),
                transaction -> FeedState.list(context.data(), transaction, feed.name()));
            Map<String, TaskView> polls = new LinkedHashMap<>();
            for (TaskView task : context.admin().tasks(feed.topic().name(), TaskQuery.ALL, STATUS_LIMIT)) {
                if (!task.finished() && !task.identifier().startsWith(LANE)) {
                    polls.merge(task.identifier(), task, (first, second) -> first.id() < second.id() ? first : second);
                }
            }
            boolean feedPaused = context.transact("Reading feed " + feed.name(), transaction -> FeedState.feedPaused(context.data(), transaction, feed.name()))
                || context.admin().topic(feed.topic().name()).map(topic -> topic.paused()).orElse(false);
            Set<String> partitions = new TreeSet<>(stored.keySet());
            partitions.addAll(polls.keySet());
            List<PartitionStatus> status = new ArrayList<>();
            for (String partition : partitions) {
                FeedState.@Nullable Stored state = stored.get(partition);
                @Nullable TaskView poll = polls.get(partition);
                @Nullable QueueState queue = poll == null ? null : poll.queueState();
                @Nullable Instant next = poll != null && (queue == QueueState.SCHEDULED || queue == QueueState.RETRYING) ? poll.runAt() : null;
                int failures = poll == null ? 0 : poll.failures();
                @Nullable Instant failingSince = poll != null && failures > 0 ? poll.firstFailedAt() : null;
                status.add(new PartitionStatus(feed.name(), partition, state == null ? null : state.cursor(),
                    state == null ? null : state.cursorUpdatedAt(), state == null ? null : state.pausedAt(), feedPaused, queue, next,
                    failures, failingSince, lag(feed, partition, state == null ? null : state.cursor())));
            }
            return status;
        }

        /** How far the partition is behind, if its source says; null if it can't, or fails to. */
        private <C> @Nullable Long lag(Feed<?, C> feed, String partition, @Nullable String stored) {
            if (feed.acknowledged() || !(feed.source() instanceof Lag<?> lag)) {
                return null;
            }
            try {
                CursorSource<?, C> source = feed.cursorSource();
                C cursor = stored == null ? source.beginning(partition) : source.cursors().decode(stored);
                @SuppressWarnings("unchecked")
                Lag<C> typed = (Lag<C>) lag;
                return typed.behind(partition, cursor);
            } catch (Exception e) {
                LOGGER.debug("Could not tell how far partition {} of feed {} is behind", partition, feed.name(), e);
                return null;
            }
        }

        boolean pause(Feed<?, ?> feed) {
            boolean stored = context.transact("Pausing feed " + feed.name(), transaction -> {
                boolean was = FeedState.feedPaused(context.data(), transaction, feed.name());
                FeedState.pauseFeed(context.data(), transaction, feed.name(), context.clock().instant());
                audit(transaction, feed, "pause feed", "", "");
                return !was;
            });
            boolean topic = context.admin().pause(feed.topic().name());
            LOGGER.info("Paused feed {}", feed.name());
            return stored || topic;
        }

        boolean resume(Feed<?, ?> feed) {
            boolean stored = context.transact("Resuming feed " + feed.name(), transaction -> {
                audit(transaction, feed, "resume feed", "", "");
                return FeedState.resumeFeed(context.data(), transaction, feed.name());
            });
            boolean topic = context.admin().resume(feed.topic().name());
            context.admin().runNow(feed.topic().name(), TaskQuery.ALL);
            LOGGER.info("Resumed feed {}", feed.name());
            return stored || topic;
        }

        void pause(Feed<?, ?> feed, String partition) {
            context.transact("Pausing partition " + partition + " of feed " + feed.name(), transaction -> {
                FeedState.pause(context.data(), transaction, feed.name(), partition, context.clock().instant());
                audit(transaction, feed, "pause", partition, "");
                return null;
            });
            LOGGER.info("Paused partition {} of feed {}", partition, feed.name());
        }

        void resume(Feed<?, ?> feed, String partition) {
            context.transact("Resuming partition " + partition + " of feed " + feed.name(), transaction -> {
                audit(transaction, feed, "resume", partition, "");
                return FeedState.resume(context.data(), transaction, feed.name(), partition);
            });
            TaskQuery poll = TaskQuery.ALL.withIdentifier(partition);
            context.admin().release(feed.topic().name(), poll);
            context.admin().runNow(feed.topic().name(), poll);
            LOGGER.info("Resumed partition {} of feed {}", partition, feed.name());
        }

        void seek(Feed<?, ?> feed, String partition, String cursor) {
            feed.cursorSource();
            context.transact("Moving the cursor of partition " + partition + " of feed " + feed.name(), transaction -> {
                String before = FeedState.read(context.data(), transaction, feed.name(), partition).cursor();
                FeedState.seek(context.data(), transaction, feed.name(), partition, cursor);
                audit(transaction, feed, "seek", partition, (before == null ? "the beginning" : before) + " -> " + cursor);
                return null;
            });
            context.admin().runNow(feed.topic().name(), TaskQuery.ALL.withIdentifier(partition));
            LOGGER.info("Moved the cursor of partition {} of feed {} to {}", partition, feed.name(), cursor);
        }

        <C> void resetToBeginning(Feed<?, C> feed, String partition) {
            CursorSource<?, C> source = feed.cursorSource();
            C beginning;
            try {
                beginning = source.beginning(partition);
            } catch (Exception e) {
                throw new IllegalStateException("Feed " + feed.name() + " can't say where partition " + partition + " begins", e);
            }
            seek(feed, partition, feed.cursorSource().cursors().encode(beginning));
        }

        @SuppressWarnings("unchecked")
        <C> void resetToLatest(Feed<?, C> feed, String partition) {
            feed.cursorSource();
            if (!(feed.source() instanceof SeeksToLatest<?> latest)) {
                throw new UnsupportedOperationException("The source of feed " + feed.name() + " can't tell where it ends now");
            }
            C end;
            try {
                end = ((SeeksToLatest<C>) latest).latest(partition);
            } catch (Exception e) {
                throw new IllegalStateException("Feed " + feed.name() + " can't say where partition " + partition + " ends", e);
            }
            seek(feed, partition, feed.cursorSource().cursors().encode(end));
        }

        <C> void seekToTime(Feed<?, C> feed, String partition, Instant time) {
            C cursor;
            try {
                cursor = timed(feed).at(partition, time);
            } catch (UnsupportedOperationException e) {
                throw e;
            } catch (Exception e) {
                throw new IllegalStateException("Feed " + feed.name() + " can't find " + time + " in partition " + partition, e);
            }
            seek(feed, partition, feed.cursorSource().cursors().encode(cursor));
        }

        <C> void seekToTime(Feed<?, C> feed, Instant time) {
            TimeSeekable<C> timed = timed(feed);
            CursorCodec<C> codec = feed.cursorSource().cursors();
            List<String> partitions;
            try {
                partitions = List.copyOf(new LinkedHashSet<>(feed.source().partitions()));
            } catch (Exception e) {
                throw new IllegalStateException("Feed " + feed.name() + " can't list its partitions", e);
            }
            Map<String, String> cursors = new LinkedHashMap<>();
            for (String partition : partitions) {
                Feed.checkPartition(partition);
                try {
                    cursors.put(partition, codec.encode(timed.at(partition, time)));
                } catch (Exception e) {
                    throw new IllegalStateException("Feed " + feed.name() + " can't find " + time + " in partition " + partition, e);
                }
            }
            context.transact("Moving every cursor of feed " + feed.name() + " to " + time, transaction -> {
                for (Map.Entry<String, String> cursor : cursors.entrySet()) {
                    FeedState.seek(context.data(), transaction, feed.name(), cursor.getKey(), cursor.getValue());
                }
                audit(transaction, feed, "seek feed", "", time + ": " + cursors.size() + " partitions");
                return null;
            });
            context.admin().runNow(feed.topic().name(), TaskQuery.ALL);
            LOGGER.info("Moved every cursor of feed {} to {}", feed.name(), time);
        }

        <E, C> String replay(Feed<E, C> feed, String partition, String from, String to) {
            Bounded<E, C> bounded = bounded(feed);
            CursorCodec<C> codec = feed.cursorSource().cursors();
            C start = codec.decode(Objects.requireNonNull(from, "from"));
            C end = codec.decode(Objects.requireNonNull(to, "to"));
            if (bounded.compare(partition, start, end) > 0) {
                throw new IllegalArgumentException("A replay's end, " + to + ", can't come before its start, " + from);
            }
            Instant now = context.clock().instant();
            String id = Long.toString(now.toEpochMilli(), 36) + "-" + Integer.toString(ThreadLocalRandom.current().nextInt(36 * 36 * 36, 36 * 36 * 36 * 36), 36);
            String encodedFrom = codec.encode(start);
            String encodedTo = codec.encode(end);
            context.transact("Starting a replay of partition " + partition + " of feed " + feed.name(), transaction -> {
                FeedState.startReplay(context.data(), transaction, feed.name(), id, partition, encodedFrom, encodedTo, now);
                audit(transaction, feed, "replay", partition, id + ": " + encodedFrom + " -> " + encodedTo);
                context.tasks(transaction).push(feed.topic(), Insertion.APPEND, laneTask(id));
                return null;
            });
            LOGGER.info("Started replay {} of partition {} of feed {}, from {} to {}", id, partition, feed.name(), encodedFrom, encodedTo);
            return id;
        }

        <C> String replayTimes(Feed<?, C> feed, String partition, Instant from, Instant to) {
            if (to.isBefore(from)) {
                throw new IllegalArgumentException("A replay's end, " + to + ", can't come before its start, " + from);
            }
            bounded(feed);
            TimeSeekable<C> timed = timed(feed);
            C start;
            C end;
            try {
                start = timed.at(partition, from);
                end = timed.at(partition, to);
            } catch (Exception e) {
                throw new IllegalStateException("Feed " + feed.name() + " can't find " + from + " or " + to + " in partition " + partition, e);
            }
            CursorCodec<C> codec = feed.cursorSource().cursors();
            return replay(feed, partition, codec.encode(start), codec.encode(end));
        }

        List<ReplayStatus> replays(Feed<?, ?> feed) {
            List<FeedState.Replay> stored = context.transact("Reading the replays of feed " + feed.name(),
                transaction -> FeedState.replays(context.data(), transaction, feed.name()));
            Map<String, QueueState> polls = new LinkedHashMap<>();
            for (TaskView task : context.admin().tasks(feed.topic().name(), TaskQuery.ALL, STATUS_LIMIT)) {
                QueueState state = task.queueState();
                if (!task.finished() && task.identifier().startsWith(LANE) && state != null) {
                    polls.put(task.identifier().substring(LANE.length()), state);
                }
            }
            return stored.stream().map(replay -> new ReplayStatus(replay.id(), feed.name(), replay.partition(), replay.from(), replay.to(),
                replay.cursor(), replay.startedAt(), polls.get(replay.id()))).toList();
        }

        boolean cancelReplay(Feed<?, ?> feed, String id) {
            boolean cancelled = context.transact("Cancelling replay " + id + " of feed " + feed.name(), transaction -> {
                Optional<FeedState.Replay> replay = FeedState.replay(context.data(), transaction, feed.name(), id);
                if (replay.isEmpty()) {
                    return false;
                }
                FeedState.cancelReplay(context.data(), transaction, feed.name(), id);
                audit(transaction, feed, "replay cancelled", replay.get().partition(), id);
                return true;
            });
            if (cancelled) {
                context.admin().cancel(feed.topic().name(), TaskQuery.ALL.withIdentifier(LANE + id));
                LOGGER.info("Cancelled replay {} of feed {}", id, feed.name());
            }
            return cancelled;
        }

        List<FeedAction> history(Feed<?, ?> feed) {
            return context.transact("Reading the history of feed " + feed.name(), transaction -> FeedState.history(context.data(), transaction, feed.name()))
                .stream().map(action -> new FeedAction(action.at(), action.action(), action.partition(), action.detail())).toList();
        }

        private void audit(StoreTransaction transaction, Feed<?, ?> feed, String action, String partition, String detail) throws SQLException {
            FeedState.audit(context.data(), transaction, feed.name(), context.clock().instant(), action, partition, detail);
        }

        OperatorView view() {
            return new FeedsView(Feeds.this, feeds);
        }
    }
}
