package io.github.khopland.pgtasks.postgres;

import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;
import io.github.khopland.pgtasks.test.tck.CoalesceTck;
import io.github.khopland.pgtasks.test.tck.CompletionTck;
import io.github.khopland.pgtasks.test.tck.DeadLetterTck;
import io.github.khopland.pgtasks.test.tck.ExtensionDataTck;
import io.github.khopland.pgtasks.test.tck.HousekeepingTck;
import io.github.khopland.pgtasks.test.tck.OperatorTck;
import io.github.khopland.pgtasks.test.tck.PollOrderingTck;
import io.github.khopland.pgtasks.test.tck.PushTck;
import io.github.khopland.pgtasks.test.tck.StoreFixture;
import io.github.khopland.pgtasks.test.tck.TopicTck;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Runs the entire store TCK against {@link PostgresTaskStore} backed by a {@code PARTITION BY RANGE (id)}
 * {@code pgtasks.task} table provisioned by {@link PartitionedHistory#install}, with a small stride so
 * tests cross partition boundaries.
 */
class PartitionedStoreTckTest {

    @RegisterExtension
    static PostgresExtension postgres = PostgresExtension.migrated(database ->
        PartitionedHistory.install(database.dataSource(),
            PartitionedHistory.Options.defaults().withPartitionStride(200).withInitialPartitions(20)));

    private PostgresDatabase database;

    @BeforeEach
    void database(PostgresDatabase database) {
        this.database = database;
    }

    private StoreFixture fixtureOnPartitionedSchema() {
        return new PostgresStoreFixture(database, database.dataSource(), TaskSchema.DEFAULT_SCHEMA);
    }

    @Nested
    class Push extends PushTck {
        @Override
        protected StoreFixture createFixture() {
            return fixtureOnPartitionedSchema();
        }
    }

    @Nested
    class PollOrdering extends PollOrderingTck {
        @Override
        protected StoreFixture createFixture() {
            return fixtureOnPartitionedSchema();
        }
    }

    @Nested
    class Coalesce extends CoalesceTck {
        @Override
        protected StoreFixture createFixture() {
            return fixtureOnPartitionedSchema();
        }
    }

    @Nested
    class Completion extends CompletionTck {
        @Override
        protected StoreFixture createFixture() {
            return fixtureOnPartitionedSchema();
        }
    }

    @Nested
    class DeadLetter extends DeadLetterTck {
        @Override
        protected StoreFixture createFixture() {
            return fixtureOnPartitionedSchema();
        }
    }

    @Nested
    class Operator extends OperatorTck {
        @Override
        protected StoreFixture createFixture() {
            return fixtureOnPartitionedSchema();
        }
    }

    @Nested
    class Housekeeping extends HousekeepingTck {
        @Override
        protected StoreFixture createFixture() {
            return fixtureOnPartitionedSchema();
        }
    }

    @Nested
    class Topic extends TopicTck {
        @Override
        protected StoreFixture createFixture() {
            return fixtureOnPartitionedSchema();
        }
    }

    @Nested
    class ExtensionData extends ExtensionDataTck {
        @Override
        protected StoreFixture createFixture() {
            return fixtureOnPartitionedSchema();
        }
    }
}
