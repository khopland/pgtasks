package io.github.khopland.pgtasks.feed;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.feed.source.SeeksToLatest;

/** The {@code feeds} view: every partition of this node's feeds, with pause, resume, seek, reset and read now. */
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
            Column.of("topic", "Topic", Column.Kind.TOPIC), Column.of("cursor", "Cursor", Column.Kind.CODE),
            Column.of("moved", "Cursor moved", Column.Kind.TIME), Column.text("poll", "Poll"),
            Column.of("next", "Next read", Column.Kind.TIME), Column.of("paused", "Paused", Column.Kind.FLAG));
    }

    @Override
    public List<Row> rows() {
        return feeds.status().stream().map(status -> {
            Map<String, Object> values = new LinkedHashMap<>();
            values.put("feed", status.feed());
            values.put("partition", status.partition());
            values.put("topic", "feed." + status.feed());
            if (status.cursor() != null) {
                values.put("cursor", status.cursor());
            }
            if (status.cursorUpdatedAt() != null) {
                values.put("moved", status.cursorUpdatedAt());
            }
            values.put("poll", status.poll() == null ? "none" : status.poll().name().toLowerCase(Locale.ROOT));
            if (status.nextPollAt() != null) {
                values.put("next", status.nextPollAt());
            }
            values.put("paused", status.paused());
            Set<String> actions = new LinkedHashSet<>();
            actions.add(status.pausedAt() != null ? "resume" : "pause");
            actions.add(status.feedPaused() ? "resume-feed" : "pause-feed");
            actions.add("seek");
            actions.add("beginning");
            Feed<?, ?> feed = declared.get(status.feed());
            if (feed != null && feed.source() instanceof SeeksToLatest<?>) {
                actions.add("latest");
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
            Action.withParameters("seek", "Seek", "Move the cursor: entries after it are read (again) from there.",
                List.of(Parameter.required("cursor", "Cursor")), (key, parameters) -> feeds.seek(feed(key), partition(key), parameters.getOrDefault("cursor", ""))),
            Action.of("beginning", "Reset to beginning", "Read the whole partition again from its beginning.",
                key -> feeds.resetToBeginning(feed(key), partition(key))),
            Action.of("latest", "Skip to latest", "Skip everything the partition has now and read only what comes after.",
                key -> feeds.resetToLatest(feed(key), partition(key))));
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
}
