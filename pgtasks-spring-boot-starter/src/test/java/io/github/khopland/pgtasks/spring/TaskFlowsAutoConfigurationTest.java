package io.github.khopland.pgtasks.spring;

import java.time.Duration;

import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.flow.Flows;
import io.github.khopland.pgtasks.flow.RunStatus;
import io.github.khopland.pgtasks.flow.WorkflowRef;
import io.github.khopland.pgtasks.flow.WorkflowRegistration;
import io.github.khopland.pgtasks.micrometer.FlowMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

/** Workflows come from WorkflowRegistration beans, run in the engine, and are measured. */
class TaskFlowsAutoConfigurationTest {

    static final WorkflowRef<String, String> GREET = WorkflowRef.of("greet", String.class, String.class);

    private static ApplicationContextRunner runner() {
        return new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(TaskAutoConfiguration.class, TaskMicrometerAutoConfiguration.class,
                TaskFlowsAutoConfiguration.class))
            .withPropertyValues("pgtasks.store=memory")
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new);
    }

    @Test
    void workflow_beans_run_in_the_engine_with_their_settings_from_properties() {
        runner().withBean("greet", WorkflowRegistration.class, () -> Flows.register(GREET, (flow, name) -> flow.step("greet", () -> "hello " + name)))
            .withPropertyValues("pgtasks.topics.flow.greet.flow.retention=7d")
            .run(context -> {
                assertThat(context).hasNotFailed().hasSingleBean(Flows.class).hasSingleBean(FlowMetrics.class);
                Flows flows = context.getBean(Flows.class);
                assertThat(flows.workflows()).extracting(registration -> registration.ref().name()).containsExactly("greet");
                context.getBean(TaskEngine.class);
                String output = flows.independently().start(GREET, "ada", "ada").await(Duration.ofSeconds(10));
                assertThat(output).isEqualTo("hello ada");
                assertThat(flows.handle(GREET, "ada").view().orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
            });
    }

    @Test
    void an_unknown_flow_setting_fails_like_any() {
        runner().withBean("greet", WorkflowRegistration.class, () -> Flows.register(GREET, (flow, name) -> name))
            .withPropertyValues("pgtasks.topics.flow.greet.flow.retenshun=7d")
            .run(context -> assertThat(context).hasFailed());
    }

    @Test
    void without_workflows_there_is_nothing() {
        runner().run(context -> assertThat(context).hasNotFailed().doesNotHaveBean(Flows.class).doesNotHaveBean(FlowMetrics.class));
        runner().withClassLoader(new FilteredClassLoader(Flows.class)).run(context -> assertThat(context).hasNotFailed()
            .doesNotHaveBean(FlowMetrics.class));
    }
}
