package io.github.khopland.pgtasks.test.tck;

import java.sql.SQLException;
import java.util.List;

import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** TCK: the registered topics, and deleting one. */
public abstract class TopicTck extends StoreTck {

    private static boolean pause(StoreFixture fixture, int topic) throws SQLException {
        Boolean changed = fixture.inTransaction(transaction -> fixture.store().pauseTopic(transaction, topic));
        return changed;
    }

    private static boolean resume(StoreFixture fixture, int topic) throws SQLException {
        Boolean changed = fixture.inTransaction(transaction -> fixture.store().resumeTopic(transaction, topic));
        return changed;
    }

    private static List<TaskStore.TopicInfo> topics(StoreFixture fixture, String... names) throws SQLException {
        // Only the test's own topics: a store's test may keep others in the background.
        List<String> wanted = List.of(names);
        return fixture.inTransaction(transaction -> fixture.store().topics(transaction)).stream()
            .filter(topic -> wanted.contains(topic.name()))
            .toList();
    }

    @Test
    void lists_every_topic_with_its_id() throws SQLException {
        StoreFixture fixture = fixture();
        int first = fixture.topic("first"), second = fixture.topic("second");

        assertThat(topics(fixture, "first", "second")).containsExactly(
            new TaskStore.TopicInfo(first, "first", null),
            new TaskStore.TopicInfo(second, "second", null));
    }

    @Test
    void a_paused_topic_takes_pushes_and_claims_nothing_until_it_is_resumed() throws SQLException {
        StoreFixture fixture = fixture();
        int topic = fixture.topic("paused"), other = fixture.topic("running");
        int node = fixture.node("node");
        fixture.push(topic, "before");

        assertThat(pause(fixture, topic)).isTrue();
        assertThat(pause(fixture, topic)).as("paused already").isFalse();
        fixture.push(topic, "while paused");
        fixture.push(other, "elsewhere");
        assertThat(fixture.claim(topic, node)).isEmpty();
        assertThat(fixture.claim(other, node)).as("only that topic").hasSize(1);
        assertThat(topics(fixture, "paused", "running")).satisfiesExactly(
            paused -> assertThat(paused.pausedAt()).isNotNull(),
            running -> assertThat(running.paused()).isFalse());

        assertThat(resume(fixture, topic)).isTrue();
        assertThat(resume(fixture, topic)).as("running already").isFalse();
        assertThat(fixture.claim(topic, node)).as("everything pushed meanwhile").hasSize(2);
        assertThat(topics(fixture, "paused")).singleElement().satisfies(resumed -> assertThat(resumed.pausedAt()).isNull());
    }

    @Test
    void a_topic_without_tasks_is_deleted() throws SQLException {
        StoreFixture fixture = fixture();
        int topic = fixture.topic("retired");
        int node = fixture.node("node");
        long id = fixture.push(topic, "a");
        fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.succeeded());

        boolean withHistory = fixture.inTransaction(transaction -> fixture.store().deleteTopic(transaction, topic));
        assertThat(withHistory).as("history left").isFalse();
        int purged = fixture.inTransaction(transaction -> fixture.store().purgeAll(transaction, topic, 10));
        assertThat(purged).isEqualTo(1);
        assertThat(fixture.view(id)).isEmpty();
        boolean deleted = fixture.inTransaction(transaction -> fixture.store().deleteTopic(transaction, topic));
        assertThat(deleted).isTrue();

        assertThat(topics(fixture, "retired")).isEmpty();
    }

    @Test
    void a_topic_with_an_unfinished_task_is_not_deleted() throws SQLException {
        StoreFixture fixture = fixture();
        int topic = fixture.topic("busy");
        long id = fixture.push(topic, "a");

        int purged = fixture.inTransaction(transaction -> fixture.store().purgeAll(transaction, topic, 10));
        assertThat(purged).as("unfinished stays").isZero();
        boolean deleted = fixture.inTransaction(transaction -> fixture.store().deleteTopic(transaction, topic));
        assertThat(deleted).isFalse();
        assertThat(topics(fixture, "busy")).hasSize(1);
        assertThat(fixture.state(id)).isEqualTo("ready");
    }
}
