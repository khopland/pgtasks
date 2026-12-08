package io.github.khopland.pgtasks.engine.extension;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class AwaitersTest {

    private final Map<String, String> finished = new ConcurrentHashMap<>();
    private final List<Set<String>> asked = new CopyOnWriteArrayList<>();
    private final AtomicBoolean broken = new AtomicBoolean();
    private final Awaiters<String, String> awaiters = new Awaiters<>(keys -> {
        asked.add(keys);
        if (broken.get()) {
            throw new SQLException("the database is down");
        }
        Map<String, String> found = new ConcurrentHashMap<>();
        keys.forEach(key -> {
            if (finished.containsKey(key)) {
                found.put(key, finished.get(key));
            }
        });
        return found;
    });

    @Test
    void a_key_already_finished_completes_at_once() {
        finished.put("a", "done");

        assertThat(awaiters.await("a")).isCompletedWithValue("done");
        assertThat(awaiters.isEmpty()).isTrue();
    }

    @Test
    void a_look_completes_every_wait_on_the_keys_that_finished() {
        CompletableFuture<String> first = awaiters.await("a");
        CompletableFuture<String> second = awaiters.await("a");
        CompletableFuture<String> other = awaiters.await("b");
        finished.put("a", "done");

        awaiters.look(Set.of("a", "c"));

        assertThat(first).isCompletedWithValue("done");
        assertThat(second).isCompletedWithValue("done");
        assertThat(other).isNotDone();
        // Only the keys someone awaits are asked about.
        assertThat(asked.getLast()).containsExactly("a");
    }

    @Test
    void look_all_asks_about_every_awaited_key() {
        CompletableFuture<String> a = awaiters.await("a");
        CompletableFuture<String> b = awaiters.await("b");
        finished.put("a", "1");
        finished.put("b", "2");

        awaiters.lookAll();

        assertThat(a).isCompletedWithValue("1");
        assertThat(b).isCompletedWithValue("2");
        assertThat(asked.getLast()).containsExactlyInAnyOrder("a", "b");
    }

    @Test
    void no_one_waiting_asks_nothing() {
        awaiters.lookAll();
        awaiters.look(Set.of("a"));

        assertThat(asked).isEmpty();
    }

    @Test
    void a_cancelled_wait_is_forgotten() {
        CompletableFuture<String> a = awaiters.await("a");
        asked.clear();

        a.cancel(false);
        awaiters.lookAll();

        assertThat(awaiters.isEmpty()).isTrue();
        assertThat(asked).isEmpty();
    }

    @Test
    void a_finder_that_throws_is_asked_again_at_the_next_look() {
        broken.set(true);
        CompletableFuture<String> a = awaiters.await("a");
        finished.put("a", "done");
        awaiters.look(Set.of("a"));
        assertThat(a).isNotDone();

        broken.set(false);
        awaiters.lookAll();

        assertThat(a).isCompletedWithValue("done");
    }
}
