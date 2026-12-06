package io.github.khopland.pgtasks.feed;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.concurrent.ThreadLocalRandom;

import io.github.khopland.pgtasks.engine.extension.ExtensionData;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;

/**
 * The feeds' state in the extension's data: {@code cursor/<feed>/<partition>} holds where a
 * partition is read from next, and {@code pause/<feed>/<partition>} is there while it is paused.
 * {@code feed-pause/<feed>} while the whole feed is. {@code replay/<feed>/<id>} holds a replay's
 * partition, range and cursor while it runs, and {@code audit/<feed>/<time>} what operators did,
 * for 30 days.
 * The cursor's version is what a poll's completion checks, so a cursor never moves from a value
 * other than the one its page was read at.
 */
final class FeedState {

    private static final String CURSOR = "cursor/";
    private static final String PAUSE = "pause/";
    private static final String FEED_PAUSE = "feed-pause/";
    private static final String REPLAY = "replay/";
    private static final String AUDIT = "audit/";
    /** How long the history of operators' actions on a feed is kept. */
    static final Duration AUDIT_TTL = Duration.ofDays(30);
    private static final int AUDIT_LIMIT = 200;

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
     * Checks, in a poll's completion, that the lane of an acknowledged feed wasn't paused while it
     * received: the same promise a pause makes for a cursor's feed, that nothing commits after it.
     *
     * @throws FeedChanged if it was, so the completion rolls back and what was received is given back
     */
    static void checkRunning(ExtensionData data, StoreTransaction transaction, String feed, String lane) throws SQLException {
        if (data.get(transaction, PAUSE + feed + "/" + lane).isPresent() || feedPaused(data, transaction, feed)) {
            throw new FeedChanged("Lane " + lane + " of feed " + feed + " was paused while it received; what it received is given back");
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

    /** A replay as stored: what it reads again, and where it has got to. */
    record Replay(String id, String partition, String from, String to, String cursor, Instant startedAt, long version) {
    }

    static void startReplay(ExtensionData data, StoreTransaction transaction, String feed, String id, String partition, String from, String to,
                            Instant at) throws SQLException {
        data.put(transaction, REPLAY + feed + "/" + id, join(partition, from, to, from, at.toString()));
    }

    static Optional<Replay> replay(ExtensionData data, StoreTransaction transaction, String feed, String id) throws SQLException {
        return data.get(transaction, REPLAY + feed + "/" + id).map(entry -> replayOf(id, entry));
    }

    static List<Replay> replays(ExtensionData data, StoreTransaction transaction, String feed) throws SQLException {
        String prefix = REPLAY + feed + "/";
        return data.list(transaction, prefix).stream().map(entry -> replayOf(entry.key().substring(prefix.length()), entry)).toList();
    }

    static boolean cancelReplay(ExtensionData data, StoreTransaction transaction, String feed, String id) throws SQLException {
        return data.delete(transaction, REPLAY + feed + "/" + id);
    }

    /** What a replay's poll succeeds with: the version it read, whether it reached its end, and the cursor after its page. */
    static String replayOutput(long version, boolean done, String next) {
        return version + "\n" + (done ? "done" : "more") + "\n" + next;
    }

    /**
     * Moves a replay on as its poll's output says, in the poll's completion, only from the version
     * the poll read; a replay that reached its end is deleted.
     *
     * @return the replay if it ended here, for the history
     * @throws FeedChanged if it was cancelled, or moved, since the poll read it
     */
    static Optional<Replay> advanceReplay(ExtensionData data, StoreTransaction transaction, String feed, String id, String output)
        throws SQLException {
        String[] parts = output.split("\n", 3);
        if (parts.length != 3) {
            throw new IllegalStateException("Not a replay's output: " + output);
        }
        long version = Long.parseLong(parts[0]);
        String key = REPLAY + feed + "/" + id;
        Optional<ExtensionEntry> current = data.getForUpdate(transaction, key);
        if (current.isEmpty() || current.get().version() != version) {
            throw new FeedChanged("Replay " + id + " of feed " + feed + " was cancelled or moved while it was read");
        }
        Replay replay = replayOf(id, current.get());
        if (parts[1].equals("done")) {
            data.deleteIf(transaction, key, version);
            return Optional.of(replay);
        }
        if (data.putIf(transaction, key, version, join(replay.partition(), replay.from(), replay.to(), parts[2], replay.startedAt().toString())).isEmpty()) {
            throw new FeedChanged("Replay " + id + " of feed " + feed + " moved while it was read");
        }
        return Optional.empty();
    }

    private static Replay replayOf(String id, ExtensionEntry entry) {
        List<String> fields = split(entry.value());
        if (fields.size() != 5) {
            throw new IllegalStateException("Not a stored replay: " + entry);
        }
        return new Replay(id, fields.get(0), fields.get(1), fields.get(2), fields.get(3), Instant.parse(fields.get(4)), entry.version());
    }

    /** One thing an operator did to a feed. */
    record Action(Instant at, String action, String partition, String detail) {
    }

    static void audit(ExtensionData data, StoreTransaction transaction, String feed, Instant at, String action, String partition, String detail)
        throws SQLException {
        String key = AUDIT + feed + "/" + String.format("%015d", at.toEpochMilli()) + "-" + Integer.toHexString(ThreadLocalRandom.current().nextInt(0x10000, 0x100000));
        data.put(transaction, key, join(at.toString(), action, partition, detail), AUDIT_TTL);
    }

    /** What operators did to the feed, the latest first. */
    static List<Action> history(ExtensionData data, StoreTransaction transaction, String feed) throws SQLException {
        List<ExtensionEntry> entries = data.list(transaction, AUDIT + feed + "/");
        List<Action> actions = new ArrayList<>();
        for (int i = entries.size() - 1; i >= 0 && actions.size() < AUDIT_LIMIT; i--) {
            List<String> fields = split(entries.get(i).value());
            if (fields.size() == 4) {
                actions.add(new Action(Instant.parse(fields.get(0)), fields.get(1), fields.get(2), fields.get(3)));
            }
        }
        return actions;
    }

    /** Fields on lines of their own, with backslashes and line breaks in them escaped. */
    static String join(String... fields) {
        StringBuilder joined = new StringBuilder();
        for (String field : fields) {
            if (!joined.isEmpty()) {
                joined.append('\n');
            }
            joined.append(field.replace("\\", "\\\\").replace("\n", "\\n"));
        }
        return joined.toString();
    }

    static List<String> split(String joined) {
        List<String> fields = new ArrayList<>();
        StringBuilder field = new StringBuilder();
        for (int i = 0; i < joined.length(); i++) {
            char c = joined.charAt(i);
            if (c == '\\' && i + 1 < joined.length()) {
                char next = joined.charAt(++i);
                field.append(next == 'n' ? '\n' : next);
            } else if (c == '\n') {
                fields.add(field.toString());
                field.setLength(0);
            } else {
                field.append(c);
            }
        }
        fields.add(field.toString());
        return fields;
    }
}
