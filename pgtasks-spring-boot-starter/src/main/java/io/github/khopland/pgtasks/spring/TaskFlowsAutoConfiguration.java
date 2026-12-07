package io.github.khopland.pgtasks.spring;

import io.github.khopland.pgtasks.flow.Flows;
import io.github.khopland.pgtasks.flow.WorkflowRegistration;
import io.github.khopland.pgtasks.micrometer.FlowMetrics;
import io.micrometer.core.instrument.MeterRegistry;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.AnyNestedCondition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;

/**
 * Workflows, from {@code pgtasks-flow}: with {@link WorkflowRegistration} beans and no
 * {@link Flows} bean of the application's, a {@code Flows} extension running every one, which the
 * engine picks up like any extension bean; with a meter registry, the workflow metrics
 * ({@link FlowMetrics}). The workflows' operator views come with the extension, in the
 * {@code tasks} endpoint and the dashboard. Each workflow's driver topic, {@code flow.<name>}, is
 * a topic like any other, so its settings are properties: {@code pgtasks.topics.flow.<name>.concurrency},
 * {@code pgtasks.topics.flow.<name>.flow.retention} (how long finished runs are kept), and
 * {@code pgtasks.extensions.flows.retention-interval}.
 *
 * <pre>{@code
 * @Bean
 * WorkflowRegistration<OrderRequest, Receipt> orderFlow(Inventory inventory) {
 *     return Flows.register(ORDER, new OrderFlow(inventory));
 * }
 * }</pre>
 */
@AutoConfiguration(after = {TaskAutoConfiguration.class, TaskMicrometerAutoConfiguration.class}, afterName = {
    "org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration",
    "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration"
})
@ConditionalOnClass(Flows.class)
public class TaskFlowsAutoConfiguration {

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnBean(WorkflowRegistration.class)
    static class Workflows {
        /** Every WorkflowRegistration bean, in the beans' order. */
        @Bean
        @ConditionalOnMissingBean
        Flows flows(ObjectProvider<WorkflowRegistration<?, ?>> workflows) {
            return Flows.of(workflows.orderedStream().toList());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "io.micrometer.core.instrument.MeterRegistry")
    static class Metrics {
        /** Bound to the registry by Spring Boot Actuator, like every MeterBinder bean. */
        @Bean
        @ConditionalOnBean(MeterRegistry.class)
        @Conditional(HasWorkflows.class)
        @ConditionalOnMissingBean
        FlowMetrics flowMetrics(Flows flows) {
            return new FlowMetrics(flows);
        }
    }

    /** A Flows bean of the application's, or workflows the one above is made of: the nested configurations' beans aren't seen by each other. */
    static final class HasWorkflows extends AnyNestedCondition {

        HasWorkflows() {
            super(ConfigurationPhase.REGISTER_BEAN);
        }

        @ConditionalOnBean(Flows.class)
        static final class Own {
        }

        @ConditionalOnBean(WorkflowRegistration.class)
        static final class Registered {
        }
    }
}
