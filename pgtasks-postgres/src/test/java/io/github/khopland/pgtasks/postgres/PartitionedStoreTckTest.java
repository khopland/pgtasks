package io.github.khopland.pgtasks.postgres;

import java.sql.SQLException;
import java.time.Duration;

import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;
import io.github.khopland.pgtasks.test.tck.CoalesceTck;
import io.github.khopland.pgtasks.test.tck.CompletionTck;
import io.github.khopland.pgtasks.test.tck.DeadLetterTck;
import io.github.khopland.pgtasks.test.tck.ExpiryTck;
import io.github.khopland.pgtasks.test.tck.HousekeepingTck;
import io.github.khopland.pgtasks.test.tck.OperatorTck;
import io.github.khopland.pgtasks.test.tck.PushTck;
import io.github.khopland.pgtasks.test.tck.StoreFixture;
import io.github.khopland.pgtasks.test.tck.TopicTck;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Runs core TCK suites against {@link PostgresHistory#partitioned()} to guarantee full parity. */
class PartitionedStoreTckTest {

    private static final PostgresHistory HISTORY = PostgresHistory.partitioned()
        .withPartitionDuration(Duration.ofHours(1))
        .withPartitionsAhead(2);

    private static PostgresExtension extension() {
        return PostgresExtension.migrated("migrated-partitioned-1h",
            database -> TaskSchema.migrate(database.dataSource(), TaskSchema.DEFAULT_SCHEMA, HISTORY));
    }

    private static PostgresStoreFixture partitionedFixture(PostgresDatabase database) {
        PostgresStoreFixture fixture = new PostgresStoreFixture(database, database.dataSource(), TaskSchema.DEFAULT_SCHEMA, HISTORY);
        try {
            fixture.store().prepare();
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        return fixture;
    }

    @Nested
    class Push extends PushTck {
        @RegisterExtension
        static PostgresExtension postgres = extension();
        private PostgresDatabase database;

        @BeforeEach
        void database(PostgresDatabase database) {
            this.database = database;
        }

        @Override
        protected StoreFixture createFixture() {
            return partitionedFixture(database);
        }
    }

    @Nested
    class Completion extends CompletionTck {
        @RegisterExtension
        static PostgresExtension postgres = extension();
        private PostgresDatabase database;

        @BeforeEach
        void database(PostgresDatabase database) {
            this.database = database;
        }

        @Override
        protected StoreFixture createFixture() {
            return partitionedFixture(database);
        }
    }

    @Nested
    class Coalesce extends CoalesceTck {
        @RegisterExtension
        static PostgresExtension postgres = extension();
        private PostgresDatabase database;

        @BeforeEach
        void database(PostgresDatabase database) {
            this.database = database;
        }

        @Override
        protected StoreFixture createFixture() {
            return partitionedFixture(database);
        }
    }

    @Nested
    class Housekeeping extends HousekeepingTck {
        @RegisterExtension
        static PostgresExtension postgres = extension();
        private PostgresDatabase database;

        @BeforeEach
        void database(PostgresDatabase database) {
            this.database = database;
        }

        @Override
        protected StoreFixture createFixture() {
            return partitionedFixture(database);
        }
    }

    @Nested
    class Operator extends OperatorTck {
        @RegisterExtension
        static PostgresExtension postgres = extension();
        private PostgresDatabase database;

        @BeforeEach
        void database(PostgresDatabase database) {
            this.database = database;
        }

        @Override
        protected StoreFixture createFixture() {
            return partitionedFixture(database);
        }
    }

    @Nested
    class DeadLetter extends DeadLetterTck {
        @RegisterExtension
        static PostgresExtension postgres = extension();
        private PostgresDatabase database;

        @BeforeEach
        void database(PostgresDatabase database) {
            this.database = database;
        }

        @Override
        protected StoreFixture createFixture() {
            return partitionedFixture(database);
        }
    }

    @Nested
    class Expiry extends ExpiryTck {
        @RegisterExtension
        static PostgresExtension postgres = extension();
        private PostgresDatabase database;

        @BeforeEach
        void database(PostgresDatabase database) {
            this.database = database;
        }

        @Override
        protected StoreFixture createFixture() {
            return partitionedFixture(database);
        }
    }

    @Nested
    class Topic extends TopicTck {
        @RegisterExtension
        static PostgresExtension postgres = extension();
        private PostgresDatabase database;

        @BeforeEach
        void database(PostgresDatabase database) {
            this.database = database;
        }

        @Override
        protected StoreFixture createFixture() {
            return partitionedFixture(database);
        }
    }
}
