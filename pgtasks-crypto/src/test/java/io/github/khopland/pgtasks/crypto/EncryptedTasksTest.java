package io.github.khopland.pgtasks.crypto;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.PayloadCodec;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.engine.Retry;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.junit.StoreKind;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.AfterEach;

import static org.assertj.core.api.Assertions.assertThat;

/** Task payloads encrypted in the queue, the history and dead letters, and shredded, in memory and on Postgres. */
class EncryptedTasksTest {

    private static final TopicRef<String> ORDERS = TopicRef.of("orders", String.class);

    private final KeyRing keys = KeyRing.generate();
    private final PayloadEncryption encryption = PayloadEncryption.builder(keys).subject(SubjectResolver.identifierPrefix('/')).build();
    private final PayloadCodec<String> codec = encryption.codec(PayloadCodec.string());
    private final List<String> handled = new CopyOnWriteArrayList<>();
    private TaskEngine engine;

    @AfterEach
    void stop() {
        if (engine != null) {
            engine.close();
        }
    }

    private TaskEngine start(TaskStore store) {
        engine = TaskEngine.builder()
            .store(store)
            .codec(String.class, codec)
            .configure("orders", tasks -> tasks.topic(ORDERS, batch -> batch.decide(task -> {
                if (task.payload().contains("fail")) {
                    return Decision.failed("refused");
                }
                handled.add(task.identifier() + "=" + task.payload());
                return Decision.success();
            }), topic -> topic.retry(Retry.none())))
            .build()
            .start();
        return engine;
    }

    private long push(Creation<String> creation) {
        return engine.tasks().independently().push(ORDERS, Insertion.APPEND, creation).findId().orElseThrow();
    }

    private TaskView find(long id) {
        return engine.admin().find(id).orElseThrow();
    }

    @EveryStore
    void payloads_are_ciphertext_in_the_queue_the_history_and_dead_letters(TaskStore store, StoreKind kind) throws Exception {
        start(store);
        long held = push(Creation.of("c-1/held", "SECRET-held").asSuspended());
        long done = push(Creation.of("c-1/done", "SECRET-done"));
        long dead = push(Creation.of("c-1/dead", "SECRET-fail"));
        TaskTester.of(engine).awaitIdle();

        assertThat(handled).containsExactly("c-1/done=SECRET-done");
        assertThat(find(held).payload()).startsWith(PayloadEncryption.PREFIX);
        assertThat(find(done).finished()).isTrue();
        assertThat(find(done).payload()).startsWith(PayloadEncryption.PREFIX);
        assertThat(find(dead).queueState()).isEqualTo(QueueState.DEAD_LETTER);
        assertThat(find(dead).payload()).startsWith(PayloadEncryption.PREFIX);
        assertThat(PayloadEncryption.keyId(find(done).payload())).isEqualTo(keys.currentKeyId("c-1"));
        if (kind == StoreKind.POSTGRES) {
            assertThat(Plaintext.rowsContaining(store, "SECRET")).isEmpty();
        }
    }

    @EveryStore
    void a_shredded_payload_finishes_filtered_without_running_and_the_others_run(TaskStore store) {
        start(store);
        long gone = push(Creation.of("c-1/a", "first").asSuspended());
        long kept = push(Creation.of("c-2/a", "second").asSuspended());
        long dead = push(Creation.of("c-1/b", "fail").asSuspended());

        keys.shred("c-1");
        engine.admin().release("orders", List.of(gone, kept, dead));
        TaskTester.of(engine).awaitIdle();

        assertThat(handled).containsExactly("c-2/a=second");
        for (long id : List.of(gone, dead)) {
            TaskView view = find(id);
            assertThat(view.outcome()).isEqualTo(Outcome.FILTERED);
            assertThat(view.output()).contains("shredded");
            assertThat(view.failures()).isZero();
        }
        assertThat(find(kept).outcome()).isEqualTo(Outcome.SUCCEEDED);
    }

    @EveryStore
    void a_dead_letter_shredded_later_is_filtered_when_revived(TaskStore store) {
        start(store);
        long dead = push(Creation.of("c-3/a", "fail"));
        TaskTester.of(engine).awaitIdle();
        assertThat(find(dead).queueState()).isEqualTo(QueueState.DEAD_LETTER);

        keys.shred("c-3");
        assertThat(engine.admin().revive("orders", List.of(dead))).isEqualTo(1);
        TaskTester.of(engine).awaitIdle();

        assertThat(find(dead).outcome()).isEqualTo(Outcome.FILTERED);
    }

    @EveryStore
    void an_operators_edited_payload_is_stored_encrypted(TaskStore store, StoreKind kind) throws Exception {
        start(store);
        long dead = push(Creation.of("c-4/a", "fail"));
        TaskTester.of(engine).awaitIdle();

        assertThat(engine.admin().reviveWithPayload("orders", dead, "SECRET-edited")).isTrue();
        assertThat(find(dead).payload()).startsWith(PayloadEncryption.PREFIX);
        assertThat(PayloadEncryption.keyId(find(dead).payload())).isEqualTo(keys.currentKeyId("c-4"));
        TaskTester.of(engine).awaitIdle();

        assertThat(handled).containsExactly("c-4/a=SECRET-edited");
        if (kind == StoreKind.POSTGRES) {
            assertThat(Plaintext.rowsContaining(store, "SECRET")).isEmpty();
        }
    }

    @EveryStore
    void merging_into_a_shredded_payload_keeps_the_pushed_one(TaskStore store) {
        start(store);
        long waiting = push(Creation.of("c-5/a", "old").withDelay(java.time.Duration.ofHours(1)));

        keys.shred("c-5");
        engine.tasks().independently().merge(ORDERS, List.of(Creation.of("c-5/a", "new")), (a, b) -> a + "+" + b);

        TaskView view = find(waiting);
        assertThat(codec.decode(view.payload())).isEqualTo("new");
    }
}
