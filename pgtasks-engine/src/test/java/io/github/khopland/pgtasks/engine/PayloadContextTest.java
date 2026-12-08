package io.github.khopland.pgtasks.engine;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.PayloadCodec;
import io.github.khopland.pgtasks.PayloadContext;
import io.github.khopland.pgtasks.PayloadShreddedException;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** What a codec is told while it encodes, what it may do to an operator's text, and a payload it says is shredded. */
class PayloadContextTest {

    private static final TopicRef<String> NOTES = TopicRef.of("notes", String.class);

    private final List<PayloadContext> contexts = new CopyOnWriteArrayList<>();
    private final List<String> handled = new CopyOnWriteArrayList<>();

    /** Stores "x:" before the text, notes the context of each encoding, and throws shredded for "gone". */
    private final PayloadCodec<String> codec = new PayloadCodec<>() {
        @Override
        public String encode(String payload) {
            contexts.add(PayloadContext.current().orElseThrow());
            return "x:" + payload;
        }

        @Override
        public String decode(String data) {
            if (data.equals("x:gone")) {
                throw new PayloadShreddedException("k-7");
            }
            if (!data.startsWith("x:")) {
                throw new IllegalArgumentException("not ours");
            }
            return data.substring(2);
        }

        @Override
        public String encodeText(String text) {
            contexts.add(PayloadContext.current().orElseThrow());
            return text.startsWith("x:") ? text : "x:" + text;
        }
    };

    private TaskEngine engine;

    @AfterEach
    void stop() {
        if (engine != null) {
            engine.close();
        }
    }

    private void start() {
        engine = TaskEngine.builder()
            .store(new InMemoryTaskStore())
            .configure("notes", tasks -> tasks
                .codec(String.class, codec)
                .topic(NOTES, batch -> batch.decide(task -> {
                    if (task.payload().equals("bad")) {
                        return Decision.failed("bad");
                    }
                    handled.add(task.payload());
                    return Decision.success();
                }), topic -> topic.retry(Retry.none())))
            .build()
            .start();
    }

    @Test
    void a_codec_is_told_the_topic_identifier_and_headers_it_encodes_for() {
        start();
        engine.tasks().independently().push(NOTES, Insertion.APPEND, Creation.of("tenant-1/a", "hello").withHeader("tenant", "acme"));

        assertThat(contexts).containsExactly(new PayloadContext("notes", "tenant-1/a", Map.of("tenant", "acme")));
        assertThat(PayloadContext.current()).isEmpty();
    }

    @Test
    void an_operators_text_is_stored_as_the_codec_stores_text() {
        start();
        long id = engine.tasks().independently().push(NOTES, "t-2", "bad").id();
        TaskTester.of(engine).awaitIdle();
        contexts.clear();

        assertThat(engine.admin().reviveWithPayload("notes", id, "good")).isTrue();
        assertThat(contexts).singleElement().extracting(PayloadContext::identifier).isEqualTo("t-2");
        assertThat(engine.admin().find(id).orElseThrow().payload()).isEqualTo("x:good");
        TaskTester.of(engine).awaitIdle();
        assertThat(handled).containsExactly("good");
    }

    @Test
    void a_shredded_payload_finishes_filtered_without_running() {
        start();
        long id = engine.tasks().independently().push(NOTES, "t-3", "gone").id();
        engine.tasks().independently().push(NOTES, "t-4", "kept");
        TaskTester.of(engine).awaitIdle();

        TaskView view = engine.admin().find(id).orElseThrow();
        assertThat(view.outcome()).isEqualTo(Outcome.FILTERED);
        assertThat(view.output()).isEqualTo("Its payload is shredded: key k-7 was deleted");
        assertThat(view.failures()).isZero();
        assertThat(handled).containsExactly("kept");
    }
}
