package io.github.khopland.pgtasks.spring.actuate;

import java.security.Principal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.Retry;
import io.github.khopland.pgtasks.engine.TaskConfigurer;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spring.TaskActuatorAutoConfiguration;
import io.github.khopland.pgtasks.spring.TaskAuditEvent;
import io.github.khopland.pgtasks.spring.TaskAuditListener;
import io.github.khopland.pgtasks.spring.TaskAutoConfiguration;
import io.github.khopland.pgtasks.spring.TaskDashboardAutoConfiguration;
import io.github.khopland.pgtasks.spring.TaskEndpoint;
import io.github.khopland.pgtasks.spring.TaskEndpointProperties;
import io.github.khopland.pgtasks.spring.TaskOperation;
import io.github.khopland.pgtasks.spring.TaskOperationAuthorizer;
import io.github.khopland.pgtasks.spring.TaskOperationRequest;
import io.github.khopland.pgtasks.spring.dashboard.ParkedTopics;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.endpoint.SecurityContext;
import org.springframework.boot.actuate.endpoint.Show;
import org.springframework.boot.actuate.endpoint.web.WebEndpointResponse;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.HttpRequestHandler;
import org.springframework.web.servlet.handler.SimpleUrlHandlerMapping;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Custom {@link TaskOperationAuthorizer} policies (per-topic access, read denials, value visibility),
 * {@link TaskEndpointProperties} binding/compatibility, and auto-configuration wiring.
 */
class TaskEndpointCustomAuthorizerTest {

    static final TopicRef<String> PUBLIC_TOPIC = TopicRef.of("public-work", String.class);
    static final TopicRef<String> SECRET_TOPIC = TopicRef.of("secret-work", String.class);

    private final TaskEngine engine = TaskEngine.builder()
        .store(new InMemoryTaskStore())
        .configure("work", tasks -> tasks
            .topic(PUBLIC_TOPIC, batch -> batch.decide(task -> Decision.failed("public error")), topic -> topic.retry(Retry.none()))
            .topic(SECRET_TOPIC, batch -> batch.decide(task -> Decision.failed("secret error")), topic -> topic.retry(Retry.none())))
        .extension(new ParkedTopics())
        .build().start();

    @AfterEach
    void stop() {
        engine.stop(Duration.ofSeconds(5));
    }

    private static SecurityContext principal(String name, String... roles) {
        Set<String> roleSet = Set.of(roles);
        Principal principal = () -> name;
        return new SecurityContext() {
            @Override
            public Principal getPrincipal() {
                return principal;
            }

            @Override
            public boolean isUserInRole(String role) {
                return roleSet.contains(role);
            }
        };
    }

    @Test
    void operation_mutating_flag_and_request_factories() {
        assertThat(TaskOperation.READ_OVERVIEW.isMutating()).isFalse();
        assertThat(TaskOperation.READ_TOPIC.isMutating()).isFalse();
        assertThat(TaskOperation.READ_TASK.isMutating()).isFalse();
        assertThat(TaskOperation.READ_VALUES.isMutating()).isFalse();
        assertThat(TaskOperation.READ_EXTENSION.isMutating()).isFalse();
        assertThat(TaskOperation.MUTATE_TASKS.isMutating()).isTrue();
        assertThat(TaskOperation.MUTATE_TOPIC.isMutating()).isTrue();
        assertThat(TaskOperation.MUTATE_EXTENSION.isMutating()).isTrue();

        assertThat(TaskOperationRequest.overview()).isEqualTo(TaskOperationRequest.of(TaskOperation.READ_OVERVIEW));
        assertThat(TaskOperationRequest.readTopic("orders")).isEqualTo(TaskOperationRequest.of(TaskOperation.READ_TOPIC).withTopic("orders"));
        assertThat(TaskOperationRequest.readTask("orders")).isEqualTo(TaskOperationRequest.of(TaskOperation.READ_TASK).withTopic("orders"));
        assertThat(TaskOperationRequest.readValues("orders")).isEqualTo(TaskOperationRequest.of(TaskOperation.READ_VALUES).withTopic("orders"));
        assertThat(TaskOperationRequest.mutateTasks("orders", "revive"))
            .isEqualTo(TaskOperationRequest.of(TaskOperation.MUTATE_TASKS).withTopic("orders").withAction("revive"));
        assertThat(TaskOperationRequest.mutateTopic("orders", "pause"))
            .isEqualTo(TaskOperationRequest.of(TaskOperation.MUTATE_TOPIC).withTopic("orders").withAction("pause"));
        assertThat(TaskOperationRequest.readExtension("breaker"))
            .isEqualTo(TaskOperationRequest.of(TaskOperation.READ_EXTENSION).withExtensionView("breaker"));
        assertThat(TaskOperationRequest.mutateExtension("breaker", "close", "orders"))
            .isEqualTo(TaskOperationRequest.of(TaskOperation.MUTATE_EXTENSION).withTopic("orders").withAction("close").withExtensionView("breaker"));
    }

    @Test
    void custom_authorizer_controls_per_topic_reads_values_and_mutations() throws Exception {
        long publicId = engine.tasks().independently().push(PUBLIC_TOPIC, Insertion.APPEND,
            Creation.of("p-1", "public-payload").withHeader("tenant", "public")).id();
        long secretId = engine.tasks().independently().push(SECRET_TOPIC, Insertion.APPEND,
            Creation.of("s-1", "secret-payload").withHeader("tenant", "secret")).id();
        TaskTester.of(engine).awaitIdle();

        List<TaskAuditEvent> audit = new ArrayList<>();
        TaskOperationAuthorizer authorizer = (request, security) -> {
            if ("secret-work".equals(request.topic())) {
                return security.isUserInRole("SECRET_OPS");
            }
            if (request.operation() == TaskOperation.READ_VALUES) {
                return "public-work".equals(request.topic()) || security.isUserInRole("SECRET_OPS");
            }
            if (request.operation() == TaskOperation.READ_EXTENSION) {
                return security.isUserInRole("EXT_VIEW");
            }
            return true;
        };
        TaskEndpoint endpoint = new TaskEndpoint(engine, authorizer, List.of(audit::add));

        SecurityContext regular = principal("claire", "OPS");
        SecurityContext privileged = principal("dana", "SECRET_OPS", "EXT_VIEW");

        // Regular user can read public-work (with values), but is denied secret-work topic, tasks, dead-letters, and task by id.
        assertThat(endpoint.read("topics", "public-work", regular).getStatus()).isEqualTo(200);
        @SuppressWarnings("unchecked")
        Map<String, Object> publicTask = (Map<String, Object>) endpoint.read("tasks", String.valueOf(publicId), regular).getBody();
        assertThat(publicTask.get("payload")).isEqualTo("public-payload");

        assertThat(endpoint.read("topics", "secret-work", regular).getStatus()).isEqualTo(403);
        assertThat(endpoint.readPart("topics", "secret-work", "dead-letters", null, null, null, null, null, null, null, null, regular).getStatus())
            .isEqualTo(403);
        assertThat(endpoint.readPart("topics", "secret-work", "tasks", null, null, null, null, null, "token=sensitive-header-val", null, null, regular)
            .getStatus()).isEqualTo(403);
        assertThat(endpoint.read("tasks", String.valueOf(secretId), regular).getStatus()).isEqualTo(403);
        assertThat(endpoint.read("extensions", "parking", regular).getStatus()).isEqualTo(403);
        assertThat(endpoint.act("topics", "secret-work", "pause", null, null, null, null, null, null, null, null, null, null, regular).getStatus())
            .isEqualTo(403);
        assertThat(endpoint.delete("topics", "secret-work", regular).getStatus()).isEqualTo(403);

        // Every denied read and mutation produced an audit event without leaking header filter values.
        assertThat(audit).hasSize(7);
        assertThat(audit).extracting(TaskAuditEvent::actor).containsOnly("claire");
        assertThat(audit).extracting(TaskAuditEvent::allowed).containsOnly(false);
        assertThat(audit).extracting(TaskAuditEvent::operation).containsExactly(
            TaskOperation.READ_TOPIC, TaskOperation.READ_TOPIC, TaskOperation.READ_TOPIC, TaskOperation.READ_TASK,
            TaskOperation.READ_EXTENSION, TaskOperation.MUTATE_TOPIC, TaskOperation.MUTATE_TOPIC);
        assertThat(audit.toString()).doesNotContain("sensitive-header-val");

        // Privileged user can read secret-work and extension view.
        assertThat(endpoint.read("topics", "secret-work", privileged).getStatus()).isEqualTo(200);
        assertThat(endpoint.read("tasks", String.valueOf(secretId), privileged).getStatus()).isEqualTo(200);
        assertThat(endpoint.read("extensions", "parking", privileged).getStatus()).isEqualTo(200);
    }

    @Test
    void denying_overview_returns_403_and_audits_the_denial() throws Exception {
        List<TaskAuditEvent> audit = new ArrayList<>();
        TaskEndpoint endpoint = new TaskEndpoint(engine, (request, security) -> request.operation() != TaskOperation.READ_OVERVIEW, List.of(audit::add));

        WebEndpointResponse<Object> response = endpoint.overview(principal("eve"));
        assertThat(response.getStatus()).isEqualTo(403);
        assertThat(response.getBody()).isEqualTo(Map.of("error", "Forbidden"));
        assertThat(audit).hasSize(1);
        assertThat(audit.getFirst().actor()).isEqualTo("eve");
        assertThat(audit.getFirst().operation()).isEqualTo(TaskOperation.READ_OVERVIEW);
        assertThat(audit.getFirst().allowed()).isFalse();

        assertThatThrownBy(endpoint::overview).isInstanceOf(SecurityException.class);
    }

    @Test
    void properties_defaults_and_autoconfiguration_binding() {
        TaskEndpointProperties configured = TaskEndpointProperties.defaults()
            .withShowValues(Show.WHEN_AUTHORIZED)
            .withRoles(Set.of("VIEW"));
        assertThat(configured.showValues()).isEqualTo(Show.WHEN_AUTHORIZED);
        assertThat(configured.roles()).containsExactly("VIEW");
        assertThat(configured.writeRoles()).isEmpty();

        ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(TaskAutoConfiguration.class, TaskActuatorAutoConfiguration.class))
            .withBean(TaskConfigurer.class, () -> tasks -> tasks.eachTask(PUBLIC_TOPIC, task -> { }))
            .withPropertyValues(
                "pgtasks.store=memory",
                "management.endpoints.web.exposure.include=tasks",
                "management.endpoint.tasks.show-values=when-authorized",
                "management.endpoint.tasks.roles=OPS_VALUES",
                "management.endpoint.tasks.write-roles=OPS_WRITE,OPS_ADMIN");

        runner.run(context -> {
            assertThat(context).hasNotFailed().hasSingleBean(TaskOperationAuthorizer.class).hasSingleBean(TaskEndpoint.class);
            TaskEndpointProperties props = context.getBean(TaskEndpointProperties.class);
            assertThat(props.showValues()).isEqualTo(Show.WHEN_AUTHORIZED);
            assertThat(props.roles()).containsExactly("OPS_VALUES");
            assertThat(props.writeRoles()).containsExactlyInAnyOrder("OPS_WRITE", "OPS_ADMIN");

            TaskOperationAuthorizer authorizer = context.getBean(TaskOperationAuthorizer.class);
            assertThat(authorizer.isAllowed(TaskOperationRequest.mutateTopic("public-work", "pause"), principal("u", "OPS_READ"))).isFalse();
            assertThat(authorizer.isAllowed(TaskOperationRequest.mutateTopic("public-work", "pause"), principal("u", "OPS_ADMIN"))).isTrue();
            assertThat(authorizer.isAllowed(TaskOperationRequest.readValues("public-work"), principal("u", "OPS_VALUES"))).isTrue();
            assertThat(authorizer.isAllowed(TaskOperationRequest.readValues("public-work"), principal("u", "OPS_ADMIN"))).isFalse();
        });

        // A user-defined TaskOperationAuthorizer bean replaces the default one.
        TaskOperationAuthorizer custom = (request, security) -> false;
        runner.withBean(TaskOperationAuthorizer.class, () -> custom)
            .withBean(TaskAuditListener.class, () -> event -> { })
            .run(context -> {
                assertThat(context).hasNotFailed().hasSingleBean(TaskOperationAuthorizer.class);
                assertThat(context.getBean(TaskOperationAuthorizer.class)).isSameAs(custom);
            });
    }

    @Test
    void dashboard_api_uses_custom_authorizer_and_audit_listener_beans() {
        List<TaskAuditEvent> events = new ArrayList<>();
        TaskOperationAuthorizer custom = (request, security) -> request.operation() != TaskOperation.READ_OVERVIEW
            && !"secret-work".equals(request.topic());

        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(TaskAutoConfiguration.class, TaskActuatorAutoConfiguration.class, TaskDashboardAutoConfiguration.class))
            .withBean(TaskConfigurer.class, () -> tasks -> tasks.eachTask(SECRET_TOPIC, task -> { }))
            .withBean(TaskOperationAuthorizer.class, () -> custom)
            .withBean(TaskAuditListener.class, () -> events::add)
            .withPropertyValues(
                "pgtasks.store=memory",
                "pgtasks.dashboard.enabled=true",
                "pgtasks.dashboard.path=/admin/pgtasks",
                "pgtasks.dashboard.api=dashboard")
            .run(context -> {
                assertThat(context).hasNotFailed();
                SimpleUrlHandlerMapping mapping = context.getBean("pgtasksDashboardHandlerMapping", SimpleUrlHandlerMapping.class);
                HttpRequestHandler api = (HttpRequestHandler) mapping.getUrlMap().get("/admin/pgtasks/api");
                assertThat(api).isNotNull();

                MockHttpServletRequest overviewReq = new MockHttpServletRequest("GET", "/admin/pgtasks/api");
                overviewReq.setUserPrincipal(() -> "frank");
                MockHttpServletResponse overviewResp = new MockHttpServletResponse();
                api.handleRequest(overviewReq, overviewResp);
                assertThat(overviewResp.getStatus()).isEqualTo(403);

                MockHttpServletRequest topicReq = new MockHttpServletRequest("POST", "/admin/pgtasks/api/topics/secret-work/pause");
                topicReq.setUserPrincipal(() -> "frank");
                MockHttpServletResponse topicResp = new MockHttpServletResponse();
                api.handleRequest(topicReq, topicResp);
                assertThat(topicResp.getStatus()).isEqualTo(403);

                assertThat(events).hasSize(2);
                assertThat(events).extracting(TaskAuditEvent::actor).containsOnly("frank");
                assertThat(events).extracting(TaskAuditEvent::allowed).containsOnly(false);
                assertThat(events).extracting(TaskAuditEvent::operation)
                    .containsExactly(TaskOperation.READ_OVERVIEW, TaskOperation.MUTATE_TOPIC);
            });
    }
}
