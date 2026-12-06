package io.github.khopland.pgtasks.feed;

import java.sql.SQLException;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;

import io.github.khopland.pgtasks.engine.extension.ExtensionData;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;

/**
 * The feeds' state in the extension's data: {@code cursor/<feed>/<partition>} holds where a
 * partition is read from next, and {@code pause/<feed>/<partition>} is there while it is paused.
 * {@code feed-pause/<feed>} while the whole feed is.
 * The cursor's version is what a poll's completion checks, so a cursor never moves from a value
 * other than the one its page was read at.
 */
final class FeedState {

    private static final String CURSOR = "cursor/";
    private static final String PAUSE = "pause/";
    private static final String FEED_PAUSE = "feed-pause/";

    private FeedState() {
    }

    /** What a poll reads before it reads the feed. */
    record Read(@Nullable String cursor, long version, boolean paused, boolean feedPaused) {
    }

    /** A partition as stored. */
    record Stored(String partition, @Nullable String cursor, @Nullable Instant cursorUpdatedAt, @Nullable Instant pausedAt) {
    }

    static Read read(ExtensionData data, StoreTransaction transaction, String feed, String partition) throws SQLException {
        Optional<ExtensionEntry> cursor = data.get(transaction, CURSOR + feed + "/" + partition);
        boolean paused = data.get(transaction, PAUSE + feed + "/" + partition).isPresent();
        boolean feedPaused = feedPaused(data, transaction, feed);
        return new Read(cursor.map(ExtensionEntry::value).orElse(null), cursor.map(ExtensionEntry::version).orElse(0L), paused, feedPaused);
    }

    /** What a poll that read a page succeeds with: the version it read at, and the cursor after the page. */
    static String output(long version, String next) {
        return version + "\n" + next;
    }

    /**
     * Moves the cursor as a poll's output says, in the poll's completion: only from the version the
     * poll read, and only while the partition isn't paused.
     *
     * @throws FeedChanged if either changed since the poll read them
     */
    static void advance(ExtensionData data, StoreTransaction transaction, String feed, String partition, String output) throws SQLException {
        int newline = output.indexOf('\n');
        if (newline < 0) {
            throw new IllegalStateException("Not a feed poll's output: " + output);
        }
        long version = Long.parseLong(output.substring(0, newline));
        String next = output.substring(newline + 1);
        String key = CURSOR + feed + "/" + partition;
        // Locked first, so an operator's pause that commits before this waits for it or is seen.
        Optional<ExtensionEntry> current = data.getForUpdate(transaction, key);
        if (data.get(transaction, PAUSE + feed + "/" + partition).isPresent() || feedPaused(data, transaction, feed)) {
            throw new FeedChanged("Partition " + partition + " of feed " + feed + " was paused while it was read; the page is read again once it is resumed");
        }
        long stored = current.map(ExtensionEntry::version).orElse(0L);
        if (stored != version || data.putIf(transaction, key, version, next).isEmpty()) {
            throw new FeedChanged("The cursor of partition " + partition + " of feed " + feed + " moved while it was read; it is read again from there");
        }
    }

    /**
     * Holds a partition's pause while a poll that found it paused suspends, in the poll's
     * completion: a resume deletes the pause only after that commits, so its release finds the poll
     * suspended rather than still running.
     *
     * @throws FeedChanged if the partition was resumed since the poll read it, so it reads again
     */
    static void holdPause(ExtensionData data, StoreTransaction transaction, String feed, String partition) throws SQLException {
        if (data.getForUpdate(transaction, PAUSE + feed + "/" + partition).isEmpty()) {
            throw new FeedChanged("Partition " + partition + " of feed " + feed + " was resumed while it was read; it is read again");
        }
    }

    static void seek(ExtensionData data, StoreTransaction transaction, String feed, String partition, String cursor) throws SQLException {
        data.put(transaction, CURSOR + feed + "/" + partition, cursor);
    }

    static void pause(ExtensionData data, StoreTransaction transaction, String feed, String partition, Instant at) throws SQLException {
        data.put(transaction, PAUSE + feed + "/" + partition, at.toString());
    }

    static boolean resume(ExtensionData data, StoreTransaction transaction, String feed, String partition) throws SQLException {
        return data.delete(transaction, PAUSE + feed + "/" + partition);
    }

    static void pauseFeed(ExtensionData data, StoreTransaction transaction, String feed, Instant at) throws SQLException {
        data.put(transaction, FEED_PAUSE + feed, at.toString());
    }

    static boolean resumeFeed(ExtensionData data, StoreTransaction transaction, String feed) throws SQLException {
        return data.delete(transaction, FEED_PAUSE + feed);
    }

    static boolean feedPaused(ExtensionData data, StoreTransaction transaction, String feed) throws SQLException {
        return data.get(transaction, FEED_PAUSE + feed).isPresent();
    }

    /** Every partition of the feed with a cursor or a pause stored, by name. */
    static Map<String, Stored> list(ExtensionData data, StoreTransaction transaction, String feed) throws SQLException {
        Map<String, @Nullable ExtensionEntry> cursors = new LinkedHashMap<>();
        Map<String, Instant> pauses = new LinkedHashMap<>();
        String cursorPrefix = CURSOR + feed + "/";
        String pausePrefix = PAUSE + feed + "/";
        for (ExtensionEntry entry : data.list(transaction, cursorPrefix)) {
            cursors.put(entry.key().substring(cursorPrefix.length()), entry);
        }
        for (ExtensionEntry entry : data.list(transaction, pausePrefix)) {
            pauses.put(entry.key().substring(pausePrefix.length()), entry.updatedAt());
        }
        Map<String, Stored> stored = new LinkedHashMap<>();
        for (String partition : union(cursors.keySet(), pauses.keySet())) {
            ExtensionEntry cursor = cursors.get(partition);
            stored.put(partition, new Stored(partition, cursor == null ? null : cursor.value(), cursor == null ? null : cursor.updatedAt(),
                pauses.get(partition)));
        }
        return stored;
    }

    private static List<String> union(Collection<String> first, Collection<String> second) {
        TreeSet<String> all = new TreeSet<>(first);
        all.addAll(second);
        return List.copyOf(all);
    }
}
