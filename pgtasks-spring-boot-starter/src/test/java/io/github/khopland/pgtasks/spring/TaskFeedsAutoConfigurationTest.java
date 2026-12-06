package io.github.khopland.pgtasks.spring;

import java.time.Duration;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskConfigurer;
import io.github.khopland.pgtasks.feed.Feed;
import io.github.khopland.pgtasks.feed.Feeds;
import io.github.khopland.pgtasks.feed.test.MemoryFeed;
import io.github.khopland.pgtasks.micrometer.FeedMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

/** The feeds' health and gauges come only with a Feeds bean, and only where they can. */
class TaskFeedsAutoConfigurationTest {

    static final TopicRef<String> EVENTS = TopicRef.of("events", String.class);

    private static ApplicationContextRunner runner() {
        return new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(TaskAutoConfiguration.class, TaskMicrometerAutoConfiguration.class,
                TaskFeedsAutoConfiguration.class))
            .withPropertyValues("pgtasks.store=memory")
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
            .withBean(TaskConfigurer.class, () -> tasks -> tasks.eachTask(EVENTS, task -> { }));
    }

    private static Feeds feeds() {
        return Feeds.of(Feed.builder("orders", MemoryFeed.<String>of()).into(EVENTS, entry -> Creation.of("orders", entry))
            .pollInterval(Duration.ofSeconds(1)).build());
    }

    @Test
    void a_feeds_bean_gets_a_health_indicator_and_gauges() {
        runner().withBean(Feeds.class, TaskFeedsAutoConfigurationTest::feeds).run(context -> {
            assertThat(context).hasNotFailed().hasSingleBean(FeedHealthIndicator.class).hasSingleBean(FeedMetrics.class);
            Health health = context.getBean(FeedHealthIndicator.class).health(true);
            assertThat(health.getStatus()).isEqualTo(Status.UP);
            assertThat(health.getDetails()).containsEntry("partitions", 1).containsEntry("failingPartitions", 0);
        });
    }

    @Test
    void without_feeds_there_is_nothing() {
        runner().run(context -> assertThat(context).hasNotFailed().doesNotHaveBean(FeedHealthIndicator.class).doesNotHaveBean(FeedMetrics.class));
        runner().withClassLoader(new FilteredClassLoader(Feeds.class))
            .run(context -> assertThat(context).hasNotFailed().doesNotHaveBean(FeedHealthIndicator.class));
    }

    @Test
    void a_node_that_only_pushes_reads_no_feed() {
        runner().withBean(Feeds.class, TaskFeedsAutoConfigurationTest::feeds).withPropertyValues("pgtasks.enabled=false").run(context -> {
            Health health = context.getBean(FeedHealthIndicator.class).health(true);
            assertThat(health.getStatus()).isEqualTo(Status.UP);
            assertThat(health.getDetails()).containsKey("processing");
        });
    }
}
