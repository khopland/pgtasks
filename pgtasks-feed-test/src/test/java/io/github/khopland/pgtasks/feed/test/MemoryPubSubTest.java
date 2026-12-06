package io.github.khopland.pgtasks.feed.test;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.feed.Feed;
import io.github.khopland.pgtasks.feed.Feeds;
import io.github.khopland.pgtasks.feed.source.LiveBridge;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Publishing in memory reaches the subscribers of the moment, and a bridged feed reads it. */
class MemoryPubSubTest {

    private static final TopicRef<String> PRICES = TopicRef.of("prices", String.class);

    @Test
    void a_message_goes_to_the_subscribers_of_the_moment() throws Exception {
        MemoryPubSub<String> pubSub = MemoryPubSub.of("eu", "us");
        assertThat(pubSub.publish("eu", "lost")).isZero();
        List<String> heard = new CopyOnWriteArrayList<>();
        AutoCloseable subscription = pubSub.subscribe("eu", heard::add);
        assertThat(pubSub.publish("eu", "a")).isOne();
        assertThat(pubSub.publish("us", "b")).isZero();
        subscription.close();
        pubSub.publish("eu", "c");
        assertThat(heard).containsExactly("a");
        assertThat(pubSub.subscribers("eu")).isZero();
        assertThat(pubSub.partitions()).containsExactly("eu", "us");
    }

    @Test
    void a_bridged_feed_pushes_what_is_published_while_it_listens() throws Exception {
        MemoryPubSub<String> pubSub = MemoryPubSub.of();
        LiveBridge<String> bridge = LiveBridge.builder(pubSub).waitTime(Duration.ofMillis(50)).build();
        Set<String> pushed = ConcurrentHashMap.newKeySet();
        TaskEngine engine = TaskEngine.builder()
            .store(new InMemoryTaskStore())
            .configure("prices", tasks -> tasks.eachTask(PRICES, task -> pushed.add(task.payload())))
            .extension(Feeds.of(Feed.builder("prices", bridge).into(PRICES, price -> Creation.of("prices", price))
                .pollInterval(Duration.ofMillis(20)).build()))
            .build()
            .start();
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (pubSub.subscribers("0") == 0 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            for (int i = 0; i < 20; i++) {
                pubSub.publish("p" + i);
            }
            while (pushed.size() < 20 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
        } finally {
            engine.close();
        }
        assertThat(pushed).hasSize(20);
        assertThat(pubSub.subscribers("0")).as("closing the engine stops listening").isZero();
    }
}
