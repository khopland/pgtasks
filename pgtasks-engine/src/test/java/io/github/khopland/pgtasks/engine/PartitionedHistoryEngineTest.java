package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.time.Period;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.SchemaMode;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.HousekeepingJob;
import io.github.khopland.pgtasks.postgres.PartitionedHistory;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies a real {@link TaskEngine} running on a partitioned {@code pgtasks.task} schema with a
 * leader {@link HousekeepingJob} that drives {@link PartitionedHistory#maintain}.
 */
class PartitionedHistoryEngineTest {

    @RegisterExtension
    static PostgresExtension postgres = PostgresExtension.empty();

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);
    private static final TopicRef<String> AUDIT = TopicRef.of("audit", String.class);

    @Test
    void leader_job_precreates_partitions_evacuates_archive_rows_and_drops_expired_partition(PostgresDatabase database) throws Exception {
        PartitionedHistory.install(database.dataSource(),
            PartitionedHistory.Options.defaults().withPartitionStride(20).withInitialPartitions(2));
        PartitionedHistory.MaintenanceOptions maintenance = PartitionedHistory.MaintenanceOptions.defaults()
            .withPartitionStride(20)
            .withPartitionsAhead(2)
            .withEvacuateToArchive(true)
            .withArchiveTopics(AUDIT.name());

        AtomicInteger workDone = new AtomicInteger();
        AtomicInteger auditDone = new AtomicInteger();

        Extension partitionMaintenance = Extension.of("partitioned-history", context ->
            context.job(HousekeepingJob.leader("partition-maintenance", Duration.ofMillis(100),
                () -> PartitionedHistory.maintain(database.dataSource(), maintenance, context.clock().instant()))));

        try (TaskEngine engine = TaskEngine.builder()
            .dataSource(database.dataSource())
            .schemaMode(SchemaMode.VALIDATE)
            .heartbeat(Duration.ofMillis(200), Duration.ofSeconds(10))
            .globals(globals -> globals.housekeeping(h -> h.purgeEvery(Duration.ofHours(1))))
            .extension(partitionMaintenance)
            .configure("test", tasks -> tasks
                .eachTask(WORK, work -> {
                    if (work.identifier().equals("poison")) {
                        throw new IllegalStateException("fatal");
                    }
                    workDone.incrementAndGet();
                }, options -> options.retry(Retry.none())
                    .retain(Outcome.SUCCEEDED, Period.ofDays(7)))
                .eachTask(AUDIT, audit -> auditDone.incrementAndGet(),
                    options -> options.retain(Outcome.SUCCEEDED, Period.ofDays(7))))
            .build()
            .start()) {

            // Push 19 tasks into task_p_0 (ids 1..19): 10 work (1 poison + 9 ok) + 9 audit, then 5 into task_p_1 (ids 20..24).
            engine.tasks().independently().push(WORK, Insertion.APPEND, List.of(
                Creation.of("poison", "bad"),
                Creation.of("w1", "ok"), Creation.of("w2", "ok"), Creation.of("w3", "ok"),
                Creation.of("w4", "ok"), Creation.of("w5", "ok"), Creation.of("w6", "ok"),
                Creation.of("w7", "ok"), Creation.of("w8", "ok"), Creation.of("w9", "ok")));
            engine.tasks().independently().push(AUDIT, Insertion.APPEND, List.of(
                Creation.of("a1", "ok"), Creation.of("a2", "ok"), Creation.of("a3", "ok"),
                Creation.of("a4", "ok"), Creation.of("a5", "ok"), Creation.of("a6", "ok"),
                Creation.of("a7", "ok"), Creation.of("a8", "ok"), Creation.of("a9", "ok")));
            engine.tasks().independently().push(WORK, Insertion.APPEND, List.of(
                Creation.of("w10", "ok"), Creation.of("w11", "ok"), Creation.of("w12", "ok"),
                Creation.of("w13", "ok"), Creation.of("w14", "ok")));

            EngineFixture.await("tasks finished and poison dead-lettered", Duration.ofSeconds(15),
                () -> workDone.get() == 14 && auditDone.get() == 9
                    && database.count("SELECT count(*) FROM pgtasks.queue WHERE state = 'dead_letter'") == 1);

            // Discard the dead letter so it finishes with outcome 'failed' (retainForever by default).
            assertThat(engine.admin().discard(WORK.name(), TaskQuery.ALL)).isEqualTo(1);

            // Backdate completed_at so task_p_0's finite-retention rows are past their 7-day retention.
            database.execute("UPDATE pgtasks.task SET completed_at = now() - interval '30 days' WHERE id < 20");

            // Wait for the leader maintenance job to pre-create upcoming partitions, evacuate archive rows, and drop task_p_0.
            EngineFixture.await("task_p_0 dropped and archived", Duration.ofSeconds(15), () -> {
                try {
                    return PartitionedHistory.partitions(database.dataSource()).stream()
                        .noneMatch(p -> p.name().equals("task_p_0"));
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });

            assertThat(PartitionedHistory.partitions(database.dataSource()))
                .extracting(PartitionedHistory.Partition::name)
                .contains("task_p_1", "task_p_2", "task_p_3");
            assertThat(database.count("SELECT count(*) FROM pgtasks.task_archive WHERE topic_name = 'work' AND outcome = 'failed'"))
                .isEqualTo(1);
            assertThat(database.count("SELECT count(*) FROM pgtasks.task_archive WHERE topic_name = 'audit' AND outcome = 'succeeded'"))
                .isEqualTo(9);
            assertThat(database.count("SELECT count(*) FROM pgtasks.task_archive")).isEqualTo(10);
        }
    }
}
