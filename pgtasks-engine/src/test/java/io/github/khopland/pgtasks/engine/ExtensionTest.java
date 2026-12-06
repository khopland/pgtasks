package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

import io.github.khopland.pgtasks.BatchHandler;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.Task;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.extension.BatchListener;
import io.github.khopland.pgtasks.engine.extension.ClaimGate;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.HandlerDecorator;
import io.github.khopland.pgtasks.engine.extension.HousekeepingJob;
import io.github.khopland.pgtasks.engine.extension.SettingKey;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Extensions: installed when the engine is built, their jobs and lifecycle actions run with it. */
class ExtensionTest {

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);

    /** Records what the engine asked of it. */
    private static final class Recording implements Extension {
        final List<String> events = new CopyOnWriteArrayList<>();
        final AtomicInteger leaderRuns = new AtomicInteger();
        final AtomicInteger nodeRuns = new AtomicInteger();
        ExtensionContext context;
        ExtensionContext.Job leaderJob;

        @Override
        public String name() {
            return "recording";
        }

        @Override
        public void install(ExtensionContext context) {
            this.context = context;
            events.add("installed");
            leaderJob = context.job(HousekeepingJob.leader("leader-count", Duration.ofHours(1), leaderRuns::incrementAndGet));
            context.job(HousekeepingJob.everyNode("node-count", Duration.ofMillis(20), nodeRuns::incrementAndGet));
            context.onStart(() -> events.add("started"));
            context.onStop(() -> events.add("stopped"));
        }
    }

    private static TaskEngineBuilder builder(InMemoryTaskStore store) {
        return TaskEngine.builder().store(store)
            .configure("work", tasks -> tasks.topic(WORK, batch -> batch.decide(task -> Decision.success())));
    }

    @Test
    void an_extension_is_installed_once_and_its_lifecycle_follows_the_engine_through_a_restart() throws Exception {
        Recording extension = new Recording();
        TaskEngine engine = builder(new InMemoryTaskStore()).extension(extension).build();
        assertThat(extension.events).containsExactly("installed");
        assertThat(engine.extensions()).containsExactly("recording");

        engine.start();
        engine.stop(Duration.ofSeconds(5));
        engine.start();
        engine.stop(Duration.ofSeconds(5));

        assertThat(extension.events).containsExactly("installed", "started", "stopped", "started", "stopped");
    }

    @Test
    void an_extension_brings_topics_whose_handlers_get_their_own_engines_context() throws Exception {
        TopicRef<String> own = TopicRef.of("own", String.class);
        List<String> handled = new CopyOnWriteArrayList<>();
        Extension extension = new Extension() {
            @Override
            public String name() {
                return "owner";
            }

            @Override
            public void install(ExtensionContext context) {
            }

            @Override
            public void topics(TaskRegistry tasks, Supplier<ExtensionContext> context) {
                assertThatThrownBy(context::get).isInstanceOf(IllegalStateException.class).hasMessageContaining("isn't installed");
                tasks.topic(own, batch -> {
                    ExtensionContext installed = context.get();
                    return batch.decide(task -> {
                        handled.add(task.payload() + "@" + installed.topics().stream().map(TopicRef::name).sorted().toList());
                        return Decision.success();
                    });
                }, options -> options.concurrency(1));
            }
        };
        InMemoryTaskStore store = new InMemoryTaskStore();
        try (TaskEngine engine = builder(store).extension(extension).build().start()) {
            assertThat(engine.admin().topic("own")).hasValueSatisfying(topic -> assertThat(topic.module()).isEqualTo("owner"));
            engine.tasks().independently().push(own, "a", "first");
            TaskTester.of(engine).drain(own);
        }
        assertThat(handled).containsExactly("first@[own, work]");
        assertThatThrownBy(() -> builder(new InMemoryTaskStore()).configure("other", tasks -> tasks.eachTask(own, task -> { }))
                .extension(extension).build())
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("Topic own is registered by both other and owner");
    }

    @Test
    void every_node_jobs_run_on_their_own_and_leader_jobs_only_on_the_leader() throws Exception {
        Recording extension = new Recording();
        ManualClock clock = ManualClock.startingNow();
        InMemoryTaskStore store = new InMemoryTaskStore(clock);
        try (TaskEngine engine = builder(store).extension(extension).build().start()) {
            EngineFixture.await("the every-node job to run a few times", Duration.ofSeconds(5), () -> extension.nodeRuns.get() >= 3);
            EngineFixture.await("this node to lead", Duration.ofSeconds(5), engine::leadsHousekeeping);
            int before = extension.leaderRuns.get();

            TaskTester.of(engine).advance(Duration.ofMinutes(1));

            assertThat(extension.leaderRuns.get()).as("advance runs the leader's jobs, the extension's too").isGreaterThan(before);
            assertThat(extension.leaderJob.runsHere()).as("the job's own lease").isTrue();
            assertThat(extension.context.clock().instant()).isEqualTo(clock.instant());
        }
    }

    @Test
    void a_message_on_an_extensions_channel_reaches_the_other_nodes_reloads() throws Exception {
        InMemoryTaskStore store = new InMemoryTaskStore();
        AtomicInteger reloads = new AtomicInteger();
        ExtensionContext[] sender = new ExtensionContext[1];
        ExtensionContext.Channel[] channel = new ExtensionContext.Channel[1];
        Extension listening = context -> context.channel("settings", reloads::incrementAndGet);
        Extension sending = context -> {
            sender[0] = context;
            channel[0] = context.channel("settings", () -> { });
        };
        try (TaskEngine ignored = builder(store).extension(listening).build().start();
             TaskEngine other = builder(store).extension(sending).build().start()) {
            int before = reloads.get();
            sender[0].transact("Notifying", transaction -> {
                channel[0].send(transaction, "changed");
                return null;
            });
            EngineFixture.await("the reload on the other node", Duration.ofSeconds(5), () -> reloads.get() > before);
            assertThat(other.extensions()).hasSize(1);
        }
        assertThatThrownBy(() -> builder(store).extension(context -> context.channel("topic", () -> { })).build())
            .hasMessageContaining("Invalid channel 'topic'");
    }

    private static final SettingKey<Integer> WINDOW = SettingKey.of("window.size", Integer.class, 10, Integer::valueOf);

    /** Declares a setting and keeps its context, to read it back. */
    private static final class Windowed implements Extension {
        ExtensionContext context;

        @Override
        public List<SettingKey<?>> settings() {
            return List.of(WINDOW);
        }

        @Override
        public void install(ExtensionContext context) {
            this.context = context;
        }
    }

    @Test
    void an_extensions_setting_layers_like_the_engines_own_and_shows_where_it_came_from() {
        TopicRef<String> plain = TopicRef.of("plain", String.class), moduled = TopicRef.of("moduled", String.class),
            own = TopicRef.of("own", String.class), overridden = TopicRef.of("overridden", String.class);
        Windowed extension = new Windowed();
        TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore()).extension(extension)
            .configure("a", tasks -> tasks.eachTask(plain, task -> { }))
            .configure("b", tasks -> tasks
                .defaults(options -> options.set(WINDOW, 20))
                .eachTask(moduled, task -> { })
                .eachTask(own, task -> { }, options -> options.set(WINDOW, 30))
                .eachTask(overridden, task -> { }))
            .overrides(Map.of("topics.overridden.window.size", "40"))
            .build();

        assertThat(extension.context.topicSetting(plain, WINDOW)).hasValue(10);
        assertThat(extension.context.topicSetting(moduled, WINDOW)).hasValue(20);
        assertThat(extension.context.topicSetting(own, WINDOW)).hasValue(30);
        assertThat(extension.context.topicSetting(overridden, WINDOW)).hasValue(40);
        assertThat(extension.context.topicSetting(TopicRef.of("elsewhere", String.class), WINDOW)).isEmpty();
        assertThat(engine.effectiveSettings()).filteredOn(settings -> settings.topic().equals("overridden")).singleElement()
            .satisfies(settings -> assertThat(settings.get("window.size"))
                .isEqualTo(new EffectiveSettings.Setting("40", EffectiveSettings.Source.OVERRIDE)));
        assertThat(engine.effectiveSettings()).filteredOn(settings -> settings.topic().equals("plain")).singleElement()
            .satisfies(settings -> assertThat(settings.get("window.size").source()).isEqualTo(EffectiveSettings.Source.DEFAULT));

        assertThatThrownBy(() -> TaskEngine.builder().store(new InMemoryTaskStore()).extension(new Windowed())
            .configure("a", tasks -> tasks.eachTask(plain, task -> { }))
            .overrides(Map.of("topics.plain.window.size", "wide", "topics.plain.window.other", "1"))
            .build())
            .hasMessageContaining("topics.plain.window.size").hasMessageContaining("topics.plain.window.other: unknown setting");
        assertThatThrownBy(() -> SettingKey.of("nodot", Integer.class, 1, Integer::valueOf)).hasMessageContaining("dotted");
    }

    @Test
    void a_duration_setting_takes_the_engines_duration_syntax() {
        SettingKey<Duration> every = SettingKey.duration("sweep.every", Duration.ofMinutes(5));
        assertThat(every.defaultValue()).isEqualTo(Duration.ofMinutes(5));
        assertThat(List.of("250ms", "30s", "5m", "2h", "7d", " 7 D ", "PT1M30S").stream().map(every::parse).toList())
            .containsExactly(Duration.ofMillis(250), Duration.ofSeconds(30), Duration.ofMinutes(5), Duration.ofHours(2), Duration.ofDays(7),
                Duration.ofDays(7), Duration.ofSeconds(90));
        assertThat(TaskEngineBuilder.duration("7d")).as("the same syntax as the engine's own settings").isEqualTo(every.parse("7d"));
        assertThatThrownBy(() -> every.parse("a week")).isInstanceOf(java.time.format.DateTimeParseException.class);
    }

    @Test
    void a_rate_limit_built_on_the_hooks_alone_holds_its_topic_back_and_a_listener_sees_every_result() throws Exception {
        TopicRef<String> limited = TopicRef.of("limited", String.class);
        List<BatchListener.Completed> seen = new CopyOnWriteArrayList<>();
        Extension listening = context -> context.batchListener((topic, tasks) -> seen.addAll(tasks));
        try (TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore())
            .extension(new NodeRateLimit(), listening)
            .configure("work", tasks -> tasks.eachTask(limited, task -> { }, options -> options.set(NodeRateLimit.RATE, 20.0)))
            .build().start()) {
            long started = System.nanoTime();
            for (int index = 0; index < 30; index++) {
                engine.tasks().independently().push(limited, "t" + index, "x");
            }
            EngineFixture.await("every task to finish", Duration.ofSeconds(10), () -> seen.size() == 30);
            Duration took = Duration.ofNanos(System.nanoTime() - started);

            assertThat(took).as("30 tasks at 20/s with a burst of 20 take at least half a second").isGreaterThan(Duration.ofMillis(450));
            assertThat(seen).extracting(BatchListener.Completed::result).containsOnly(TaskObserver.Result.SUCCEEDED);
            assertThat(seen).extracting(BatchListener.Completed::identifier).doesNotHaveDuplicates();
        }
        assertThatThrownBy(() -> ClaimGate.Permit.atMost(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void every_granted_permit_is_settled_once_even_when_another_gate_holds_the_claim_back() throws Exception {
        List<String> settled = new CopyOnWriteArrayList<>();
        List<Integer> wanted = new CopyOnWriteArrayList<>();
        AtomicInteger asked = new AtomicInteger();
        ClaimGate reserving = new ClaimGate() {
            @Override
            public Permit permit(TopicRef<?> topic, int want) {
                wanted.add(want);
                return Permit.atMost(2);
            }

            @Override
            public void claimed(TopicRef<?> topic, List<Long> taskIds) {
                settled.add("reserving " + taskIds.size());
            }
        };
        // Holds the first two claims back, then lets everything through.
        ClaimGate holding = (topic, want) -> asked.incrementAndGet() <= 2
            ? ClaimGate.Permit.waitFor(Duration.ofMillis(5)) : ClaimGate.Permit.ANY;
        try (TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore())
            .extension(context -> context.claimGate(reserving), context -> context.claimGate(holding))
            .configure("work", tasks -> tasks.eachTask(WORK, task -> { }, options -> options.batchSize(7)))
            .build().start()) {
            engine.tasks().independently().push(WORK, "a", "x");
            // A poll held by a gate counts as empty for awaitIdle, so quiet alone can arrive after
            // only two permits. Wait for the claim the holding gate lets through before stopping.
            EngineFixture.await("the third permit to settle", Duration.ofSeconds(5), () -> settled.contains("reserving 1"));
            TaskTester.of(engine).awaitIdle();
        }
        assertThat(wanted).first().isEqualTo(7);
        assertThat(settled).hasSameSizeAs(wanted).startsWith("reserving 0", "reserving 0", "reserving 1");
    }

    @Test
    void decorators_wrap_every_handler_the_first_outermost() throws Exception {
        List<String> calls = new CopyOnWriteArrayList<>();
        Function<String, Extension> named = name -> Extension.of(name, context -> context.handlerDecorator(new HandlerDecorator() {
            @Override
            public <T> BatchHandler<T> decorate(TopicRef<T> topic, BatchHandler<T> handler) {
                return batch -> {
                    calls.add(name + " before " + topic.name());
                    try {
                        return handler.handle(batch);
                    } finally {
                        calls.add(name + " after");
                    }
                };
            }
        }));
        try (TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore())
            .extension(named.apply("outer"), named.apply("inner"))
            .configure("work", tasks -> tasks.eachTask(WORK, task -> calls.add("handler")))
            .build().start()) {
            engine.tasks().independently().push(WORK, "a", "x");
            TaskTester.of(engine).awaitIdle();
        }
        assertThat(calls).containsExactly("outer before work", "inner before work", "handler", "inner after", "outer after");
    }

    /** An observer that stores headers with each push and records what it sees. */
    private static TaskObserver recording(String name, Map<String, String> headers, List<String> seen) {
        return new TaskObserver() {
            @Override
            public PushObservation pushing(TopicRef<?> topic, int tasks) {
                return new PushObservation() {
                    @Override
                    public Map<String, String> headers() {
                        return headers;
                    }

                    @Override
                    public void close() {
                    }
                };
            }

            @Override
            public void pushed(TopicRef<?> topic, List<Pushed> results) {
                seen.add(name + " pushed " + topic.name());
            }

            @Override
            public BatchObservation batch(TopicRef<?> topic, List<Task<?>> tasks) {
                seen.add(name + " batch " + topic.name());
                return BatchObservation.NONE;
            }
        };
    }

    @Test
    void an_extensions_observer_sees_pushes_and_batches_next_to_the_builders() throws Exception {
        List<String> seen = new CopyOnWriteArrayList<>();
        List<Map<String, String>> handled = new CopyOnWriteArrayList<>();
        Extension tracing = context -> context.observer(recording("extension", Map.of("trace", "extension", "extension-only", "e"), seen));
        try (TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore())
            .observer(recording("builder", Map.of("trace", "builder"), seen))
            .extension(tracing)
            .configure("work", tasks -> tasks.topic(WORK, batch -> batch.decide(task -> {
                handled.add(task.task().headers());
                return Decision.success();
            })))
            .build().start()) {
            engine.tasks().independently().push(WORK, "a", "x");
            TaskTester.of(engine).awaitIdle();
        }
        // The push is reported after its commit, which the batch may already have followed.
        assertThat(seen).filteredOn(each -> each.contains("pushed")).containsExactly("builder pushed work", "extension pushed work");
        assertThat(seen).filteredOn(each -> each.contains("batch")).containsExactly("builder batch work", "extension batch work");
        assertThat(handled).singleElement().satisfies(headers -> assertThat(headers)
            .containsEntry("trace", "builder")
            .containsEntry("extension-only", "e"));
    }

    @Test
    void an_extension_gets_its_capability_from_the_provider_for_its_store_once_per_store() {
        InMemoryTaskStore store = new InMemoryTaskStore();
        Windowed extension = new Windowed();
        builder(store).extension(extension).build();

        TestCapabilities.StoreName name = extension.context.capability(TestCapabilities.StoreName.class);
        assertThat(name.name()).isEqualTo("memory");
        assertThatThrownBy(() -> extension.context.capability(Runnable.class))
            .hasMessageContaining("No java.lang.Runnable for InMemoryTaskStore");

        Windowed other = new Windowed();
        builder(store).extension(other).build();
        assertThat(other.context.capability(TestCapabilities.StoreName.class)).as("another engine on the store gets the same one").isSameAs(name);
        Windowed elsewhere = new Windowed();
        builder(new InMemoryTaskStore()).extension(elsewhere).build();
        assertThat(elsewhere.context.capability(TestCapabilities.StoreName.class)).as("another store gets its own").isNotSameAs(name);
    }

    @Test
    void a_job_that_throws_runs_again() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        Extension failing = context -> context.job(HousekeepingJob.everyNode("failing", Duration.ofMillis(10), () -> {
            runs.incrementAndGet();
            throw new IllegalStateException("boom");
        }));
        try (TaskEngine ignored = builder(new InMemoryTaskStore()).extension(failing).build().start()) {
            EngineFixture.await("the failing job to run again", Duration.ofSeconds(5), () -> runs.get() >= 3);
        }
    }

    @Test
    void an_extension_that_fails_to_install_fails_the_build_and_one_comes_too_late_after_prepare() {
        Extension broken = context -> {
            throw new IllegalArgumentException("missing configuration");
        };
        assertThatThrownBy(() -> builder(new InMemoryTaskStore()).extension(broken).build())
            .hasMessageContaining("could not be installed").hasMessageContaining("missing configuration");

        TaskEngine engine = builder(new InMemoryTaskStore()).build().prepare();
        assertThatThrownBy(() -> engine.install(context -> { })).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> HousekeepingJob.leader("never", Duration.ZERO, () -> { })).hasMessageContaining("must be positive");
    }
}
