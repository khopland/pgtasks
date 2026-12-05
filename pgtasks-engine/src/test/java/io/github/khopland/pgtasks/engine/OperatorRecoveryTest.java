package io.github.khopland.pgtasks.engine;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.PayloadCodec;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskSearch;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** An operator's recovery tools: a dead letter revived with an edited payload, a task replayed, and a search across topics. */
class OperatorRecoveryTest {

    private static final TopicRef<Integer> AMOUNTS = TopicRef.of("amounts", Integer.class);
    private static final TopicRef<String> NOTES = TopicRef.of("notes", String.class);

    /** Amounts as decimal text, stored as payload type "v2"; a payload of type "v1" is refused, as an old format would be. */
    private static final PayloadCodec<Integer> CODEC = new PayloadCodec<>() {
        @Override
        public String encode(Integer payload) {
            return payload.toString();
        }

        @Override
        public Integer decode(String data) {
            return Integer.valueOf(data);
        }

        @Override
        public Integer decode(String data, @Nullable String payloadType) {
            if ("v1".equals(payloadType)) {
                throw new IllegalArgumentException("v1 is no longer read");
            }
            return decode(data);
        }

        @Override
        public String type() {
            return "v2";
        }
    };

    private TaskEngine engine;
    private final Set<Integer> handled = ConcurrentHashMap.newKeySet();

    @AfterEach
    void stop() {
        if (engine != null) {
            engine.close();
        }
    }

    /** Dead-letters a negative amount at once; handles the rest. */
    private TaskEngine start(InMemoryTaskStore store) {
        engine = TaskEngine.builder()
            .store(store)
            .globals(globals -> globals.maxPayloadLength(20))
            .configure("module", tasks -> tasks
                .codec(Integer.class, CODEC)
                .topic(AMOUNTS, batch -> batch.decide(task -> {
                    if (task.payload() < 0) {
                        return Decision.failed("negative amount");
                    }
                    handled.add(task.payload());
                    return Decision.success();
                }), topic -> topic.retry(Retry.none()))
                .eachTask(NOTES, task -> { }))
            .build()
            .start();
        return engine;
    }

    private long deadLetter(int amount) {
        long id = engine.tasks().independently().push(AMOUNTS, Insertion.APPEND, Creation.of("order-" + amount, amount).withReference("req-" + amount))
            .id();
        TaskTester.of(engine).awaitIdle();
        assertThat(engine.admin().find(id).orElseThrow().state()).isEqualTo("dead_letter");
        return id;
    }

    @Test
    @DisplayName("A dead letter revived with an edited payload runs with it, and keeps its payload type")
    void a_dead_letter_revived_with_an_edited_payload_runs_with_it() {
        start(new InMemoryTaskStore());
        long id = deadLetter(-5);

        assertThat(engine.admin().reviveWithPayload("amounts", id, "5")).isTrue();
        TaskTester.of(engine).awaitIdle();

        TaskView done = engine.admin().find(id).orElseThrow();
        assertThat(done.state()).isEqualTo("succeeded");
        assertThat(done.payload()).isEqualTo("5");
        assertThat(done.payloadType()).isEqualTo("v2");
        assertThat(handled).containsExactly(5);
    }

    @Test
    @DisplayName("An edited payload that doesn't decode, or can't be stored, is refused and nothing changes")
    void an_edited_payload_that_does_not_decode_is_refused() {
        start(new InMemoryTaskStore());
        long id = deadLetter(-5);

        assertThatThrownBy(() -> engine.admin().reviveWithPayload("amounts", id, "five"))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("doesn't decode with the codec of amounts")
            .hasMessageContaining("five");
        assertThatThrownBy(() -> engine.admin().reviveWithPayload("amounts", id, "5", "v1"))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("as payload type v1")
            .hasMessageContaining("no longer read");
        assertThatThrownBy(() -> engine.admin().reviveWithPayload("amounts", id, "1".repeat(21)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("exceeding the limit of 20");
        assertThatThrownBy(() -> engine.admin().reviveWithPayload("amounts", id, "5\u0000"))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("NUL");

        TaskView unchanged = engine.admin().find(id).orElseThrow();
        assertThat(unchanged.state()).isEqualTo("dead_letter");
        assertThat(unchanged.payload()).isEqualTo("-5");
        assertThat(unchanged.payloadType()).isEqualTo("v2");
    }

    @Test
    @DisplayName("Only a dead letter of the topic is revived with an edited payload, on a node that processes the topic")
    void only_a_dead_letter_of_the_topic_is_revived_with_an_edited_payload() {
        InMemoryTaskStore store = new InMemoryTaskStore();
        start(store);
        long dead = deadLetter(-5);
        long done = engine.tasks().independently().push(AMOUNTS, "fine", 3).id();
        TaskTester.of(engine).awaitIdle();

        assertThat(engine.admin().reviveWithPayload("amounts", done, "4")).as("finished").isFalse();
        assertThat(engine.admin().reviveWithPayload("amounts", 999_999L, "4")).as("missing").isFalse();
        assertThat(engine.admin().reviveWithPayload("notes", dead, "4")).as("another topic's").isFalse();
        assertThat(engine.admin().find(dead).orElseThrow().payload()).isEqualTo("-5");
        assertThatThrownBy(() -> engine.admin().reviveWithPayload("missing", dead, "4")).isInstanceOf(IllegalStateException.class);

        try (TaskEngine bystander = TaskEngine.builder().store(store).node("bystander").build().prepare()) {
            assertThatThrownBy(() -> bystander.admin().reviveWithPayload("amounts", dead, "4"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("doesn't process topic amounts");
        }
        assertThat(engine.admin().find(dead).orElseThrow().state()).isEqualTo("dead_letter");
    }

    @Test
    @DisplayName("A replayed task runs again as the original's child, with its identifier, payload, headers and reference")
    void a_replayed_task_runs_again_as_the_originals_child() {
        start(new InMemoryTaskStore());
        long original = engine.tasks().independently().push(AMOUNTS, Insertion.APPEND, Creation.of("order-3", 3).withReference("req-3")
            .withHeaders(Map.of("tenant", "north"))).id();
        TaskTester.of(engine).awaitIdle();
        handled.clear();

        long replayed = engine.admin().replay(original);
        TaskTester.of(engine).awaitIdle();

        assertThat(replayed).isNotEqualTo(original);
        TaskView again = engine.admin().find(replayed).orElseThrow();
        assertThat(again.state()).isEqualTo("succeeded");
        assertThat(again.topic()).isEqualTo("amounts");
        assertThat(again.identifier()).isEqualTo("order-3");
        assertThat(again.reference()).isEqualTo("req-3");
        assertThat(again.payload()).isEqualTo("3");
        assertThat(again.payloadType()).isEqualTo("v2");
        assertThat(again.headers()).containsEntry("tenant", "north");
        assertThat(again.parentId()).isEqualTo(original);
        assertThat(again.rootId()).isEqualTo(original);
        assertThat(handled).containsExactly(3);
        assertThat(engine.admin().flow(original, 10)).extracting(TaskView::id).containsExactly(original, replayed);
        long twice = engine.admin().replay(replayed);
        assertThat(engine.admin().find(twice).orElseThrow().rootId()).as("the root is kept").isEqualTo(original);
    }

    @Test
    @DisplayName("A dead letter can be replayed beside it; a task that will still run, or none, can't be")
    void a_dead_letter_is_replayed_and_a_running_one_is_refused() {
        start(new InMemoryTaskStore());
        long dead = deadLetter(-5);
        engine.admin().pause("amounts");
        long queued = engine.tasks().independently().push(AMOUNTS, "queued", 1).id();

        long replayed = engine.admin().replay(dead);
        assertThat(engine.admin().find(replayed).orElseThrow().state()).isEqualTo("ready");
        assertThat(engine.admin().find(dead).orElseThrow().state()).as("the original stays").isEqualTo("dead_letter");
        assertThatThrownBy(() -> engine.admin().replay(queued))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("ready");
        assertThatThrownBy(() -> engine.admin().replay(999_999L)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("A search finds tasks of every topic by reference or identifier, newest first")
    void a_search_finds_tasks_of_every_topic() {
        start(new InMemoryTaskStore());
        long amount = engine.tasks().independently().push(AMOUNTS, Insertion.APPEND, Creation.of("order-1", 1).withReference("req-1")).id();
        TaskTester.of(engine).awaitIdle();
        long note = engine.tasks().independently().push(NOTES, Insertion.APPEND, Creation.of("order-1", "note").withReference("req-1")).id();
        engine.tasks().independently().push(NOTES, Insertion.APPEND, Creation.of("order-2", "other").withReference("req-2"));

        assertThat(engine.admin().search(TaskSearch.byReference("req-1"), 10)).extracting(TaskView::id).containsExactly(note, amount);
        assertThat(engine.admin().search(TaskSearch.byIdentifier("order-1"), 1)).extracting(TaskView::id).containsExactly(note);
        assertThat(engine.admin().search(TaskSearch.byIdentifier("order-1").before(note), 10)).extracting(TaskView::id)
            .containsExactly(amount);
        assertThatThrownBy(() -> engine.admin().search(TaskSearch.byReference("req-1"), 0)).isInstanceOf(IllegalArgumentException.class);
        assertThat(List.of(TaskSearch.byIdentifier("a").withReference("b"))).first().hasToString("TaskSearch[identifier=a, reference=b]");
    }
}
