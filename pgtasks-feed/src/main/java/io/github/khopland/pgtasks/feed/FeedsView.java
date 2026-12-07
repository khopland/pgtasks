package io.github.khopland.pgtasks.feed;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.feed.source.Bounded;
import io.github.khopland.pgtasks.feed.source.LiveBridge;
import io.github.khopland.pgtasks.feed.source.SeeksToLatest;
import io.github.khopland.pgtasks.feed.source.TimeSeekable;

/**
 * The {@code feeds} view: every partition of this node's feeds, with how far behind it is and
 * whether its reads fail, and pause, resume, read now, and what of seek, reset and replay its source
 * can do.
 */
final class FeedsView implements OperatorView {

    private final Feeds feeds;
    private final Map<String, Feed<?, ?>> declared;

    FeedsView(Feeds feeds, Map<String, Feed<?, ?>> declared) {
        this.feeds = feeds;
        this.declared = declared;
    }

    @Override
    public String name() {
        return "feeds";
    }

    @Override
    public String title() {
        return "Feeds";
    }

    @Override
    public String note() {
        return "Each partition is read by one node at a time; its cursor moves in the commit that pushes what was read. "
            + "Pausing a partition throws away a page being read; Pause feed stops every partition.";
    }

    @Override
    public List<Column> columns() {
        return List.of(Column.of("feed", "Feed", Column.Kind.CODE), Column.of("partition", "Partition", Column.Kind.CODE),
            Column.of("topic", "Topic", Column.Kind.TOPIC), Column.text("source", "Reads"), Column.of("source-type", "Source", Column.Kind.CODE),
            Column.of("into", "Into", Column.Kind.TOPIC), Column.of("cursor", "Cursor", Column.Kind.CODE),
            Column.text("lag", "Lag"), Column.of("moved", "Cursor moved", Column.Kind.TIME), Column.text("poll", "Poll"),
            Column.of("next", "Next read", Column.Kind.TIME), Column.of("failing", "Failing since", Column.Kind.TIME),
            Column.text("failures", "Failures"), Column.of("paused", "Paused", Column.Kind.FLAG));
    }

    @Override
    public List<Row> rows() {
        return feeds.status().stream().map(status -> {
            Map<String, Object> values = new LinkedHashMap<>();
            values.put("feed", status.feed());
            values.put("partition", status.partition());
            values.put("topic", "feed." + status.feed());
            Feed<?, ?> feed = declared.get(status.feed());
            if (feed != null) {
                values.put("source", description(feed));
                values.put("source-type", feed.source().getClass().getSimpleName());
                values.put("into", feed.targets().stream().map(TopicRef::name).toList());
            }
            if (status.cursor() != null) {
                values.put("cursor", status.cursor());
            }
            if (status.lag() != null) {
                values.put("lag", status.lag());
            }
            if (status.cursorUpdatedAt() != null) {
                values.put("moved", status.cursorUpdatedAt());
            }
            values.put("poll", status.poll() == null ? "none" : status.poll().name().toLowerCase(Locale.ROOT));
            if (status.nextPollAt() != null) {
                values.put("next", status.nextPollAt());
            }
            if (status.failingSince() != null) {
                values.put("failing", status.failingSince());
            }
            if (status.failures() > 0) {
                values.put("failures", status.failures());
            }
            values.put("paused", status.paused());
            Set<String> actions = new LinkedHashSet<>();
            actions.add(status.pausedAt() != null ? "resume" : "pause");
            actions.add(status.feedPaused() ? "resume-feed" : "pause-feed");
            actions.add("read-now");
            // A live feed has no position: moving its cursor only hands it to another node.
            if (feed != null && !feed.acknowledged() && !(feed.source() instanceof LiveBridge<?>)) {
                actions.add("seek");
                actions.add("beginning");
            }
            if (feed != null && feed.source() instanceof SeeksToLatest<?>) {
                actions.add("latest");
            }
            if (feed != null && feed.source() instanceof TimeSeekable<?>) {
                actions.add("seek-time");
                actions.add("seek-feed-time");
            }
            if (feed != null && feed.source() instanceof Bounded<?, ?>) {
                actions.add("replay");
                if (feed.source() instanceof TimeSeekable<?>) {
                    actions.add("replay-time");
                }
            }
            return new Row(status.feed() + "/" + status.partition(), values, actions);
        }).toList();
    }

    @Override
    public List<Action> actions() {
        return List.of(
            Action.of("pause", "Pause", "Stop reading this partition. A page being read now is thrown away.",
                key -> feeds.pause(feed(key), partition(key))),
            Action.of("resume", "Resume", null, key -> feeds.resume(feed(key), partition(key))),
            Action.of("pause-feed", "Pause feed", "Stop reading every partition of this feed.", key -> feeds.pause(feed(key))),
            Action.of("resume-feed", "Resume feed", null, key -> feeds.resume(feed(key))),
            Action.of("read-now", "Read now", null, key -> feeds.pollNow(feed(key))),
            Action.withParameters("seek", "Seek", "Move the cursor: entries after it are read (again) from there.",
                List.of(Parameter.required("cursor", "Cursor")), (key, parameters) -> feeds.seek(feed(key), partition(key), parameters.getOrDefault("cursor", ""))),
            Action.of("beginning", "Reset to beginning", "Read the whole partition again from its beginning.",
                key -> feeds.resetToBeginning(feed(key), partition(key))),
            Action.of("latest", "Skip to latest", "Skip everything the partition has now and read only what comes after.",
                key -> feeds.resetToLatest(feed(key), partition(key))),
            Action.withParameters("seek-time", "Seek to time", "Move the cursor to a time (ISO-8601, such as 2026-12-06T10:00:00Z).",
                List.of(Parameter.required("time", "Time")),
                (key, parameters) -> feeds.seekToTime(feed(key), partition(key), Instant.parse(parameters.getOrDefault("time", "")))),
            Action.withParameters("seek-feed-time", "Seek feed to time",
                "Move the cursor of every partition of this feed to a time (ISO-8601), together.",
                List.of(Parameter.required("time", "Time")),
                (key, parameters) -> feeds.seekToTime(feed(key), Instant.parse(parameters.getOrDefault("time", "")))),
            Action.withParameters("replay", "Replay", "Read the entries between two cursors again, beside the live reading.",
                List.of(Parameter.required("from", "From cursor"), Parameter.required("to", "To cursor")),
                (key, parameters) -> feeds.replay(feed(key), partition(key), parameters.getOrDefault("from", ""), parameters.getOrDefault("to", ""))),
            Action.withParameters("replay-time", "Replay times", "Read the entries between two times (ISO-8601) again, beside the live reading.",
                List.of(Parameter.required("from", "From"), Parameter.required("to", "To")),
                (key, parameters) -> feeds.replay(feed(key), partition(key), Instant.parse(parameters.getOrDefault("from", "")),
                    Instant.parse(parameters.getOrDefault("to", "")))));
    }

    /** What the feed's source says it reads, or its class's name if it can't say. */
    private static String description(Feed<?, ?> feed) {
        try {
            String description = feed.source().description();
            return description == null || description.isBlank() ? feed.source().getClass().getSimpleName() : description;
        } catch (RuntimeException e) {
            return feed.source().getClass().getSimpleName();
        }
    }

    private static String feed(String key) {
        int slash = key.indexOf('/');
        if (slash <= 0) {
            throw new IllegalArgumentException("Not a feed partition: " + key);
        }
        return key.substring(0, slash);
    }

    private static String partition(String key) {
        return key.substring(key.indexOf('/') + 1);
    }

    /** The {@code feed-replays} view: the replays still running, with cancel. */
    static final class Replays implements OperatorView {

        private final Feeds feeds;

        Replays(Feeds feeds) {
            this.feeds = feeds;
        }

        @Override
        public String name() {
            return "feed-replays";
        }

        @Override
        public String title() {
            return "Feed replays";
        }

        @Override
        public String note() {
            return "Parts of a partition read again beside the live reading; their tasks carry the " + Feeds.REPLAY_HEADER + " header.";
        }

        @Override
        public List<Column> columns() {
            return List.of(Column.of("id", "Replay", Column.Kind.CODE), Column.of("feed", "Feed", Column.Kind.CODE),
                Column.of("partition", "Partition", Column.Kind.CODE), Column.of("from", "From", Column.Kind.CODE),
                Column.of("to", "To", Column.Kind.CODE), Column.of("cursor", "At", Column.Kind.CODE),
                Column.of("started", "Started", Column.Kind.TIME), Column.text("poll", "Poll"));
        }

        @Override
        public List<Row> rows() {
            return feeds.feeds().stream().flatMap(feed -> feeds.replays(feed.name()).stream()).map(replay -> {
                Map<String, Object> values = new LinkedHashMap<>();
                values.put("id", replay.id());
                values.put("feed", replay.feed());
                values.put("partition", replay.partition());
                values.put("from", replay.from());
                values.put("to", replay.to());
                values.put("cursor", replay.cursor());
                values.put("started", replay.startedAt());
                values.put("poll", replay.poll() == null ? "none" : replay.poll().name().toLowerCase(Locale.ROOT));
                return new Row(replay.feed() + "/" + replay.id(), values, Set.of("cancel"));
            }).toList();
        }

        @Override
        public List<Action> actions() {
            return List.of(Action.of("cancel", "Cancel", "Stop this replay. A page being read now is thrown away.", key -> {
                if (!feeds.cancelReplay(feed(key), partition(key))) {
                    throw new IllegalStateException("No running replay " + key);
                }
            }));
        }
    }

    /** The {@code feed-history} view: what operators did to the feeds in the last 30 days. */
    static final class History implements OperatorView {

        private static final int ROWS = 100;

        private final Feeds feeds;

        History(Feeds feeds) {
            this.feeds = feeds;
        }

        @Override
        public String name() {
            return "feed-history";
        }

        @Override
        public String title() {
            return "Feed history";
        }

        @Override
        public String note() {
            return "Pauses, seeks and replays of the last 30 days, the latest first.";
        }

        @Override
        public List<Column> columns() {
            return List.of(Column.of("at", "When", Column.Kind.TIME), Column.of("feed", "Feed", Column.Kind.CODE), Column.text("action", "Action"),
                Column.of("partition", "Partition", Column.Kind.CODE), Column.of("detail", "Detail", Column.Kind.CODE));
        }

        @Override
        public List<Row> rows() {
            record Done(String feed, FeedAction action) {
            }
            List<Done> all = new ArrayList<>();
            for (Feed<?, ?> feed : feeds.feeds()) {
                feeds.history(feed.name()).forEach(action -> all.add(new Done(feed.name(), action)));
            }
            all.sort(Comparator.comparing((Done done) -> done.action().at()).reversed());
            List<Row> rows = new ArrayList<>();
            for (Done done : all.subList(0, Math.min(ROWS, all.size()))) {
                Map<String, Object> values = new LinkedHashMap<>();
                values.put("at", done.action().at());
                values.put("feed", done.feed());
                values.put("action", done.action().action());
                values.put("partition", done.action().partition());
                values.put("detail", done.action().detail());
                rows.add(new Row(done.feed() + "/" + rows.size(), values, Set.of()));
            }
            return rows;
        }
    }
}
