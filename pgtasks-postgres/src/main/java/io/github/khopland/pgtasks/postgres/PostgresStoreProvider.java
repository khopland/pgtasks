package io.github.khopland.pgtasks.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Collectors;
import javax.sql.DataSource;

import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.SchemaMode;
import io.github.khopland.pgtasks.spi.StoreProvider;
import io.github.khopland.pgtasks.spi.TaskStore;

/** Lets {@code TaskEngine.builder().dataSource(ds)} find the Postgres store. */
public final class PostgresStoreProvider implements StoreProvider {

    /** Created by {@link java.util.ServiceLoader}, not by applications. */
    public PostgresStoreProvider() {
    }

    @Override
    public boolean supports(DataSource dataSource) {
        try (Connection connection = dataSource.getConnection()) {
            return connection.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT).contains("postgres");
        } catch (SQLException e) {
            throw new IllegalStateException("Could not inspect the DataSource", e);
        }
    }

    @Override
    public TaskStore create(DataSource dataSource, Map<String, String> options) {
        String mode = options.getOrDefault("schema-mode", "migrate");
        String schema = options.getOrDefault("schema", TaskSchema.DEFAULT_SCHEMA);
        PostgresHistory history = parseHistory(options);
        return PostgresTaskStore.builder(dataSource)
            .schemaMode(SchemaMode.of(mode))
            .schema(schema)
            .history(history)
            .build();
    }

    private static PostgresHistory parseHistory(Map<String, String> options) {
        String layout = options.getOrDefault("history", "unpartitioned").trim().toLowerCase(Locale.ROOT);
        if (layout.equals("unpartitioned")) {
            return PostgresHistory.unpartitioned();
        }
        if (!layout.equals("partitioned")) {
            throw new IllegalArgumentException("Unknown Postgres history layout '" + layout + "': expected unpartitioned or partitioned");
        }
        PostgresHistory history = PostgresHistory.partitioned();
        String duration = options.get("partition-duration");
        if (duration != null && !duration.isBlank()) {
            Duration parsed = Retention.parse(duration).duration();
            if (parsed == null) {
                throw new IllegalArgumentException("partition-duration must be finite, not '" + duration + "'");
            }
            history = history.withPartitionDuration(parsed);
        }
        String ahead = options.get("partitions-ahead");
        if (ahead != null && !ahead.isBlank()) {
            history = history.withPartitionsAhead(Integer.parseInt(ahead.trim()));
        }
        String evacuate = options.get("evacuate-to-archive");
        if (evacuate != null && !evacuate.isBlank()) {
            history = history.withEvacuateToArchive(Boolean.parseBoolean(evacuate.trim()));
        }
        String archiveTopics = options.get("archive-topics");
        if (archiveTopics != null && !archiveTopics.isBlank()) {
            Set<String> topics = Arrays.stream(archiveTopics.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toSet());
            history = history.withArchiveTopics(topics);
        }
        return history;
    }

    @Override
    public OptionalInt poolSize(DataSource dataSource) {
        return PoolInfo.maximumSize(dataSource);
    }
}
