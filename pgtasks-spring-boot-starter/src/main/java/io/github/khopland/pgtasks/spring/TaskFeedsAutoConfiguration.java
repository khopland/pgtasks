package io.github.khopland.pgtasks.spring;

import io.github.khopland.pgtasks.feed.Feeds;
import io.github.khopland.pgtasks.micrometer.FeedMetrics;
import io.micrometer.core.instrument.MeterRegistry;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.health.autoconfigure.contributor.ConditionalOnEnabledHealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * With a {@link Feeds} bean, from {@code pgtasks-feed}: the {@code feeds} health indicator
 * ({@link FeedHealthIndicator}) with Spring Boot Actuator, and the feed gauges
 * ({@link FeedMetrics}) with a meter registry. The feeds' operator views come with the extension,
 * in the {@code tasks} endpoint and the dashboard, and their settings are properties like any
 * extension's: {@code pgtasks.topics.feed.<name>.feed.page-size},
 * {@code pgtasks.topics.feed.<name>.feed.poll-interval} and
 * {@code pgtasks.extensions.feeds.keeper-interval}.
 */
@AutoConfiguration(after = {TaskAutoConfiguration.class, TaskMicrometerAutoConfiguration.class}, afterName = {
    "org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration",
    "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration"
})
@ConditionalOnClass(Feeds.class)
@ConditionalOnBean(Feeds.class)
public class TaskFeedsAutoConfiguration {

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "io.micrometer.core.instrument.MeterRegistry")
    static class Metrics {
        /** Bound to the registry by Spring Boot Actuator, like every MeterBinder bean. */
        @Bean
        @ConditionalOnBean(MeterRegistry.class)
        @ConditionalOnMissingBean
        FeedMetrics feedMetrics(Feeds feeds) {
            return new FeedMetrics(feeds);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = {
        "org.springframework.boot.health.contributor.HealthIndicator",
        "org.springframework.boot.health.autoconfigure.contributor.ConditionalOnEnabledHealthIndicator"
    })
    static class Health {
        @Bean
        @ConditionalOnMissingBean(name = "feedsHealthIndicator")
        @ConditionalOnEnabledHealthIndicator("feeds")
        FeedHealthIndicator feedsHealthIndicator(Feeds feeds, TaskProperties properties) {
            return new FeedHealthIndicator(feeds, properties.enabled());
        }
    }
}
