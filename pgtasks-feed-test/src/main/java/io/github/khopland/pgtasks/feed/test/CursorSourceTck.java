package io.github.khopland.pgtasks.feed.test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.feed.Feed;
import io.github.khopland.pgtasks.feed.Feeds;
import io.github.khopland.pgtasks.feed.source.Bounded;
import io.github.khopland.pgtasks.feed.source.CursorCodec;
import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.source.Page;
import io.github.khopland.pgtasks.feed.source.SeeksToLatest;
import io.github.khopland.pgtasks.feed.source.TimeSeekable;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * What every {@link CursorSource} must do for pgtasks to read it: extend this in a test of your
 * source, with a fresh, empty feed per test, a way to append entries to it, and an id per entry.
 *
 * <pre>{@code
 * class JsonSeqSourceTest extends CursorSourceTck<Event, Long> {
 *     protected CursorSource<Event, Long> newSource() { ... a feed of its own, empty ... }
 *     protected List<String> append(CursorSource<Event, Long> source, String partition, int count) { ... }
 *     protected String id(Event entry) { return entry.id(); }
 * }
 * }</pre>
 *
 * <p>A source that sees appends only after a while, as a broker may, overrides {@link #patience}:
 * reads are repeated until they find what was appended or that much time has passed.
 *
 * @param <E> an entry
 * @param <C> the cursor
 */
public abstract class CursorSourceTck<E, C> {

    private static final TopicRef<String> READ = TopicRef.of("tck-read", String.class);

    private @Nullable CursorSource<E, C> source;

    /** A feed of its own, empty: one per test. It is opened before the test and closed after. */
    protected abstract CursorSource<E, C> newSource() throws Exception;

    /** Appends {@code count} entries to a partition of the source's feed, and says their ids, in order. */
    protected abstract List<String> append(CursorSource<E, C> source, String partition, int count) throws Exception;

    /** The id of an entry, as {@link #append} said it. */
    protected abstract String id(E entry);

    /** How long an appended entry may take to be readable. None unless overridden. */
    protected Duration patience() {
        return Duration.ZERO;
    }

    @BeforeEach
    final void openSource() throws Exception {
        source = newSource();
        source.open();
    }

    @AfterEach
    final void closeSource() throws Exception {
        if (source != null) {
            source.close();
        }
    }

    /** The source under test. */
    protected final CursorSource<E, C> source() {
        return Objects.requireNonNull(source, "source");
    }

    private String partition() throws Exception {
        return source().partitions().getFirst();
    }

    @Test
    void its_partitions_are_named_as_feeds_need() throws Exception {
        List<String> partitions = source().partitions();
        assertThat(partitions).isNotEmpty().doesNotHaveDuplicates();
        assertThat(partitions).allSatisfy(partition -> assertThat(partition).isNotBlank().hasSizeLessThanOrEqualTo(Feed.MAX_PARTITION_LENGTH));
    }

    @Test
    void an_empty_feed_reads_nothing_and_keeps_its_cursor() throws Exception {
        String partition = partition();
        C beginning = source().beginning(partition);
        Page<E, C> page = source().read(partition, beginning, 10);
        assertThat(page.entries()).isEmpty();
        assertThat(encode(page.next())).isEqualTo(encode(beginning));
        assertThat(page.hasMore()).isFalse();
    }

    @Test
    void entries_are_read_oldest_first_page_by_page() throws Exception {
        String partition = partition();
        List<String> appended = append(source(), partition, 25);
        List<String> read = new ArrayList<>();
        C cursor = source().beginning(partition);
        long deadline = deadline();
        while (read.size() < appended.size() && System.nanoTime() < deadline) {
            Page<E, C> page = source().read(partition, cursor, 10);
            assertThat(page.entries()).as("a page holds at most what was asked").hasSizeLessThanOrEqualTo(10);
            page.entries().forEach(entry -> read.add(id(entry)));
            cursor = page.next();
            if (page.entries().isEmpty()) {
                Thread.sleep(20);
            }
        }
        assertThat(read).containsExactlyElementsOf(appended);
        Page<E, C> after = source().read(partition, cursor, 10);
        assertThat(after.entries()).as("nothing after the last entry").isEmpty();
        assertThat(after.hasMore()).isFalse();
    }

    @Test
    void a_read_from_a_cursor_is_repeatable() throws Exception {
        String partition = partition();
        List<String> appended = append(source(), partition, 10);
        C cursor = readAtLeast(partition, source().beginning(partition), 4).next();
        Page<E, C> first = source().read(partition, cursor, 100);
        Page<E, C> second = source().read(partition, cursor, 100);
        assertThat(ids(second)).isEqualTo(ids(first));
        assertThat(encode(second.next())).isEqualTo(encode(first.next()));
        assertThat(appended).endsWith(ids(first).toArray(String[]::new));
    }

    @Test
    void cursors_come_back_from_their_codec_the_same() throws Exception {
        String partition = partition();
        append(source(), partition, 6);
        CursorCodec<C> codec = source().cursors();
        C cursor = readAtLeast(partition, source().beginning(partition), 3).next();
        C decoded = codec.decode(codec.encode(cursor));
        assertThat(codec.encode(decoded)).isEqualTo(codec.encode(cursor));
        assertThat(ids(source().read(partition, decoded, 100))).isEqualTo(ids(source().read(partition, cursor, 100)));
        assertThat(codec.encode(codec.decode(codec.encode(source().beginning(partition))))).isEqualTo(encode(source().beginning(partition)));
    }

    @Test
    void what_is_appended_later_is_read_after_the_cursor() throws Exception {
        String partition = partition();
        List<String> first = append(source(), partition, 5);
        Read<C> all = readAll(partition, source().beginning(partition), first.size());
        assertThat(all.ids()).containsExactlyElementsOf(first);
        List<String> later = append(source(), partition, 3);
        assertThat(readAll(partition, all.cursor(), later.size()).ids()).containsExactlyElementsOf(later);
    }

    @Test
    void the_latest_cursor_skips_what_there_is() throws Exception {
        assumeTrue(source() instanceof SeeksToLatest<?>, "the source doesn't seek to the latest entry");
        @SuppressWarnings("unchecked")
        SeeksToLatest<C> latest = (SeeksToLatest<C>) source();
        String partition = partition();
        append(source(), partition, 5);
        readAll(partition, source().beginning(partition), 5);
        C end = latest.latest(partition);
        assertThat(source().read(partition, end, 100).entries()).isEmpty();
        List<String> later = append(source(), partition, 2);
        assertThat(readAll(partition, end, later.size()).ids()).containsExactlyElementsOf(later);
    }

    @Test
    void a_bounded_source_says_where_each_entry_ends() throws Exception {
        assumeTrue(source() instanceof Bounded<?, ?>, "the source isn't Bounded, so it can't be replayed");
        @SuppressWarnings("unchecked")
        Bounded<E, C> bounded = (Bounded<E, C>) source();
        String partition = partition();
        List<String> appended = append(source(), partition, 6);
        C beginning = source().beginning(partition);
        Read<C> all = readAll(partition, beginning, appended.size());
        Page<E, C> page = source().read(partition, beginning, 100);
        C previous = beginning;
        for (int i = 0; i < page.entries().size(); i++) {
            C after = bounded.after(partition, page.entries().get(i));
            assertThat(bounded.compare(partition, previous, after)).as("cursors in order").isNegative();
            assertThat(bounded.compare(partition, after, after)).isZero();
            List<String> rest = ids(source().read(partition, after, 100));
            assertThat(rest).as("a read from after entry %d", i).isEqualTo(all.ids().subList(i + 1, all.ids().size()));
            previous = after;
        }
        assertThat(encode(previous)).as("after the last entry is where the feed ends").isEqualTo(encode(all.cursor()));
    }

    @Test
    void a_time_seekable_source_finds_the_past_and_the_future() throws Exception {
        assumeTrue(source() instanceof TimeSeekable<?>, "the source isn't TimeSeekable");
        @SuppressWarnings("unchecked")
        TimeSeekable<C> timed = (TimeSeekable<C>) source();
        String partition = partition();
        List<String> appended = append(source(), partition, 4);
        readAll(partition, source().beginning(partition), appended.size());
        assertThat(readAll(partition, timed.at(partition, Instant.EPOCH), appended.size()).ids())
            .as("everything is after 1970").containsExactlyElementsOf(appended);
        assertThat(source().read(partition, timed.at(partition, Instant.now().plus(Duration.ofDays(3650))), 100).entries())
            .as("nothing is ten years ahead").isEmpty();
    }

    @Test
    void feeds_read_it_whole_and_once_when_a_commit_is_lost() throws Exception {
        String partition = partition();
        List<String> appended = append(source(), partition, 30);
        List<String> pushed = new CopyOnWriteArrayList<>();
        Feed<E, C> feed = Feed.builder("tck", source())
            .into(READ, entry -> Creation.of("tck", id(entry)))
            .pageSize(7)
            .pollInterval(Duration.ofMillis(20))
            .build();
        try (TaskEngine engine = TaskEngine.builder()
                .store(new InMemoryTaskStore())
                .configure("tck", tasks -> tasks.eachTask(READ, task -> pushed.add(task.payload())))
                .extension(Feeds.of(feed))
                .build()) {
            TaskTester tester = TaskTester.of(engine);
            tester.deliverTwice(feed.topic());
            engine.start();
            long deadline = deadline() + Duration.ofSeconds(10).toNanos();
            while (new HashSet<>(pushed).size() < appended.size() && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            tester.awaitIdle();
        }
        assertThat(pushed).containsExactlyInAnyOrderElementsOf(appended);
    }

    private record Read<C>(List<String> ids, C cursor) {
    }

    private Read<C> readAll(String partition, C from, int count) throws Exception {
        List<String> ids = new ArrayList<>();
        C cursor = from;
        long deadline = deadline();
        do {
            Page<E, C> page = source().read(partition, cursor, 100);
            page.entries().forEach(entry -> ids.add(id(entry)));
            cursor = page.next();
            if (ids.size() < count && page.entries().isEmpty()) {
                Thread.sleep(20);
            }
        } while (ids.size() < count && System.nanoTime() < deadline);
        return new Read<>(ids, cursor);
    }

    private Page<E, C> readAtLeast(String partition, C from, int count) throws Exception {
        long deadline = deadline();
        Page<E, C> page;
        do {
            page = source().read(partition, from, count);
            if (page.entries().size() < count) {
                Thread.sleep(20);
            }
        } while (page.entries().size() < count && System.nanoTime() < deadline);
        assertThat(page.entries()).as("the first %d entries", count).hasSize(count);
        return page;
    }

    private List<String> ids(Page<E, C> page) {
        return page.entries().stream().map(this::id).toList();
    }

    private String encode(C cursor) {
        return source().cursors().encode(cursor);
    }

    private long deadline() {
        return System.nanoTime() + patience().toNanos() + Duration.ofSeconds(1).toNanos();
    }
}
