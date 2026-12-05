package io.github.khopland.pgtasks.fanin;

import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;
import java.util.TreeMap;

import io.github.khopland.pgtasks.engine.TaskObserver;

import org.jspecify.annotations.Nullable;

/**
 * An open barrier as kept in {@code extension_data}.
 *
 * <p>Version 2 (0.4.0) is {@code 2|expected|succeeded|createdAtMillis|RESULT=n,RESULT=n|taskId|RESULT|identifier},
 * the last three fields naming the first unsuccessful child (empty if none) with the identifier
 * last, so it may hold any character. Version 1 (0.3.x) is {@code expected,completed,createdAtMillis},
 * where every completed child had succeeded or been filtered; it is still read, and rewritten as
 * version 2 the next time a child of the barrier finishes.
 *
 * <p>Unsuccessful results are kept by name so a result a newer node wrote still counts here.
 */
record BarrierState(int expected, int succeeded, Map<String, Integer> unsuccessfulResults,
                    @Nullable FirstFailure firstUnsuccessful, Instant createdAt) {

    private static final String V2 = "2|";

    /** The first child that finished unsuccessfully. */
    record FirstFailure(long taskId, String result, String identifier) {
    }

    BarrierState {
        unsuccessfulResults = Map.copyOf(unsuccessfulResults);
    }

    static BarrierState opened(int expected, Instant createdAt) {
        return new BarrierState(expected, 0, Map.of(), null, createdAt);
    }

    int unsuccessful() {
        int total = 0;
        for (int count : unsuccessfulResults.values()) {
            total += count;
        }
        return total;
    }

    int finished() {
        return succeeded + unsuccessful();
    }

    /** This state with these children counted. */
    BarrierState plus(int moreSucceeded, Map<String, Integer> moreUnsuccessful, @Nullable FirstFailure first) {
        if (moreSucceeded == 0 && moreUnsuccessful.isEmpty()) {
            return this;
        }
        Map<String, Integer> merged = new TreeMap<>(unsuccessfulResults);
        moreUnsuccessful.forEach((result, count) -> merged.merge(result, count, Integer::sum));
        return new BarrierState(expected, succeeded + moreSucceeded, merged,
            firstUnsuccessful != null ? firstUnsuccessful : first, createdAt);
    }

    /** The unsuccessful results this version knows, by result. */
    Map<TaskObserver.Result, Integer> knownResults() {
        Map<TaskObserver.Result, Integer> known = new EnumMap<>(TaskObserver.Result.class);
        unsuccessfulResults.forEach((name, count) -> {
            TaskObserver.Result result = resultOf(name);
            if (result != null) {
                known.merge(result, count, Integer::sum);
            }
        });
        return known;
    }

    JoinSummary.@Nullable Child firstChild() {
        if (firstUnsuccessful == null) {
            return null;
        }
        TaskObserver.Result result = resultOf(firstUnsuccessful.result());
        return result == null ? null : new JoinSummary.Child(firstUnsuccessful.taskId(), firstUnsuccessful.identifier(), result);
    }

    JoinSummary summary(String rule, String barrierKey, JoinSummary.Reason reason) {
        return new JoinSummary(rule, barrierKey, reason, expected, succeeded, unsuccessful(), knownResults(), firstChild());
    }

    String encode() {
        StringBuilder out = new StringBuilder(V2)
            .append(expected).append('|')
            .append(succeeded).append('|')
            .append(createdAt.toEpochMilli()).append('|');
        boolean first = true;
        for (Map.Entry<String, Integer> entry : new TreeMap<>(unsuccessfulResults).entrySet()) {
            if (!first) {
                out.append(',');
            }
            first = false;
            out.append(entry.getKey()).append('=').append(entry.getValue());
        }
        out.append('|');
        if (firstUnsuccessful != null) {
            out.append(firstUnsuccessful.taskId()).append('|')
                .append(firstUnsuccessful.result()).append('|')
                .append(firstUnsuccessful.identifier());
        } else {
            out.append("||");
        }
        return out.toString();
    }

    static BarrierState decode(String key, String value) {
        try {
            return value.startsWith(V2) ? decodeV2(value) : decodeV1(value);
        } catch (RuntimeException e) {
            throw new IllegalStateException("FanIn entry " + key + " is corrupted: " + value, e);
        }
    }

    private static BarrierState decodeV1(String value) {
        String[] parts = value.split(",", -1);
        if (parts.length != 3) {
            throw new IllegalArgumentException("expected expected,completed,createdAt");
        }
        return new BarrierState(
            Integer.parseInt(parts[0]),
            Integer.parseInt(parts[1]),
            Map.of(),
            null,
            Instant.ofEpochMilli(Long.parseLong(parts[2])));
    }

    private static BarrierState decodeV2(String value) {
        String[] parts = value.split("\\|", 8);
        if (parts.length != 8) {
            throw new IllegalArgumentException("expected 8 fields, not " + parts.length);
        }
        Map<String, Integer> results = new TreeMap<>();
        if (!parts[4].isEmpty()) {
            for (String pair : parts[4].split(",", -1)) {
                int eq = pair.indexOf('=');
                if (eq < 1) {
                    throw new IllegalArgumentException("bad result count " + pair);
                }
                results.merge(pair.substring(0, eq), Integer.parseInt(pair.substring(eq + 1)), Integer::sum);
            }
        }
        FirstFailure first = parts[5].isEmpty() ? null : new FirstFailure(Long.parseLong(parts[5]), parts[6], parts[7]);
        return new BarrierState(
            Integer.parseInt(parts[1]),
            Integer.parseInt(parts[2]),
            results,
            first,
            Instant.ofEpochMilli(Long.parseLong(parts[3])));
    }

    private static TaskObserver.@Nullable Result resultOf(String name) {
        for (TaskObserver.Result result : TaskObserver.Result.values()) {
            if (result.name().equals(name)) {
                return result;
            }
        }
        return null;
    }
}
