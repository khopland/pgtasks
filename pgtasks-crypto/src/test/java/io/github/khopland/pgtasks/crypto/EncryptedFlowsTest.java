package io.github.khopland.pgtasks.crypto;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import io.github.khopland.pgtasks.PayloadCodec;
import io.github.khopland.pgtasks.PayloadShreddedException;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.flow.EventView;
import io.github.khopland.pgtasks.flow.Flows;
import io.github.khopland.pgtasks.flow.RunFailedException;
import io.github.khopland.pgtasks.flow.RunHandle;
import io.github.khopland.pgtasks.flow.RunStatus;
import io.github.khopland.pgtasks.flow.RunView;
import io.github.khopland.pgtasks.flow.SignalRef;
import io.github.khopland.pgtasks.flow.Workflow;
import io.github.khopland.pgtasks.flow.WorkflowRef;
import io.github.khopland.pgtasks.jackson.JacksonPayloadCodecs;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.junit.StoreKind;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.AfterEach;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A workflow's input, output, step results, published values and signals encrypted, and shredded, in memory and on Postgres. */
class EncryptedFlowsTest {

    record TaxReturn(String taxpayer, int income) {
    }

    record Approval(String note) {
    }

    record Progress(String text) {
    }

    record Assessment(String registration, int tax, String note) {
    }

    static final WorkflowRef<TaxReturn, Assessment> ASSESS = WorkflowRef.of("assess", TaxReturn.class, Assessment.class);
    static final SignalRef<Approval> APPROVAL = SignalRef.of("approval", Approval.class);

    private final KeyRing keys = KeyRing.generate();
    private final AtomicInteger compensations = new AtomicInteger();
    private TaskEngine engine;
    private boolean manualClock;

    @AfterEach
    void stop() {
        if (engine != null) {
            engine.close();
        }
    }

    private Workflow<TaxReturn, Assessment> assess() {
        return (flow, taxReturn) -> {
            String registration = flow.step("register", () -> "SECRET-registration-" + taxReturn.taxpayer());
            flow.onFailure("unregister", () -> compensations.incrementAndGet());
            int tax = flow.step("compute", () -> taxReturn.income() / 4);
            flow.publish("progress", new Progress("SECRET-progress"));
            Approval approval = flow.await(APPROVAL);
            return new Assessment(registration, tax, approval.note());
        };
    }

    private Flows start(TaskStore store, SubjectResolver subjects) {
        manualClock = store.clock() instanceof ManualClock;
        PayloadEncryption encryption = PayloadEncryption.builder(keys).subject(subjects).build();
        Flows flows = Flows.of(Flows.register(ASSESS, assess()));
        engine = TaskEngine.builder()
            .store(store)
            .codecs(encryption.codecs(new JacksonPayloadCodecs(JsonMapper.builder().build())))
            .codec(String.class, encryption.codec(PayloadCodec.string()))
            .extension(flows)
            .build()
            .start();
        return flows;
    }

    private void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            Thread.sleep(20);
            if (manualClock) {
                TaskTester.of(engine).advance(Duration.ofMillis(500));
            }
        }
    }

    private void awaitStatus(RunHandle<?> run, RunStatus status) throws InterruptedException {
        await(run + " to be " + status, () -> run.view().map(view -> view.status() == status).orElse(false));
    }

    private static void assertEncrypted(Flows flows, RunView run) {
        assertThat(run.input()).startsWith(PayloadEncryption.PREFIX);
        assertThat(flows.journal(run.runId())).isNotEmpty().allSatisfy(event -> {
            if (event.result() != null && !event.kind().equals("await")) {
                assertThat(event.result()).as(event.kind() + " " + event.name()).startsWith(PayloadEncryption.PREFIX);
            }
        });
    }

    @EveryStore
    void every_value_of_a_run_is_ciphertext_and_reads_back(TaskStore store, StoreKind kind) throws Exception {
        Flows flows = start(store, SubjectResolver.identifierPrefix('/'));

        RunHandle<Assessment> run = flows.independently().start(ASSESS, "tp-1/2026", new TaxReturn("SECRET-taxpayer", 400));
        awaitStatus(run, RunStatus.WAITING);
        assertThat(run.query("progress", Progress.class)).contains(new Progress("SECRET-progress"));
        flows.independently().signal(ASSESS, "tp-1/2026", APPROVAL, new Approval("SECRET-approved"));

        assertThat(run.await(Duration.ofSeconds(30))).isEqualTo(new Assessment("SECRET-registration-SECRET-taxpayer", 100, "SECRET-approved"));
        RunView view = run.view().orElseThrow();
        assertThat(view.output()).startsWith(PayloadEncryption.PREFIX);
        assertEncrypted(flows, view);
        assertThat(flows.journal(view.runId())).extracting(EventView::kind).contains("step", "signal");
        assertThat(PayloadEncryption.keyId(view.input())).isEqualTo(keys.currentKeyId("tp-1"));
        if (kind == StoreKind.POSTGRES) {
            assertThat(Plaintext.rowsContaining(store, "SECRET")).isEmpty();
        }
    }

    @EveryStore
    void a_signal_an_operator_types_is_stored_and_journaled_encrypted(TaskStore store, StoreKind kind) throws Exception {
        Flows flows = start(store, SubjectResolver.identifierPrefix('/'));
        RunHandle<Assessment> run = flows.independently().start(ASSESS, "tp-2/2026", new TaxReturn("tp-2", 40));
        awaitStatus(run, RunStatus.WAITING);

        OperatorView runs = engine.operatorViews().stream().filter(view -> view.name().equals("flow-runs")).findFirst().orElseThrow();
        runs.actions().stream().filter(action -> action.name().equals("signal")).findFirst().orElseThrow()
            .execute(Long.toString(run.view().orElseThrow().runId()), Map.of("name", "approval", "payload", "{\"note\": \"SECRET-typed\"}"));

        assertThat(run.await(Duration.ofSeconds(30)).note()).isEqualTo("SECRET-typed");
        assertEncrypted(flows, run.view().orElseThrow());
        if (kind == StoreKind.POSTGRES) {
            assertThat(Plaintext.rowsContaining(store, "SECRET")).isEmpty();
        }
    }

    @EveryStore
    void a_run_whose_values_are_shredded_fails_without_compensating(TaskStore store) throws Exception {
        // The input under the shared key, so the run replays to its steps; their results under the taxpayer's.
        Flows flows = start(store, (context, value) -> value instanceof TaxReturn ? null : SubjectResolver.identifierPrefix('/').subject(context, value));
        RunHandle<Assessment> run = flows.independently().start(ASSESS, "tp-3/2026", new TaxReturn("tp-3", 40));
        awaitStatus(run, RunStatus.WAITING);

        assertThat(keys.shred("tp-3")).isEqualTo(1);
        flows.independently().signal(ASSESS, "tp-3/2026", APPROVAL, new Approval("too late"));

        awaitStatus(run, RunStatus.FAILED);
        assertThat(run.view().orElseThrow().error()).contains("shredded");
        assertThat(compensations).hasValue(0);
        assertThatThrownBy(() -> run.await(Duration.ofSeconds(1))).isInstanceOf(RunFailedException.class);
        TaskTester.of(engine).awaitIdle();
    }

    @EveryStore
    void a_finished_runs_output_shredded_later_cant_be_read(TaskStore store) throws Exception {
        Flows flows = start(store, SubjectResolver.identifierPrefix('/'));
        RunHandle<Assessment> run = flows.independently().start(ASSESS, "tp-4/2026", new TaxReturn("tp-4", 40));
        awaitStatus(run, RunStatus.WAITING);
        flows.independently().signal(ASSESS, "tp-4/2026", APPROVAL, new Approval("ok"));
        assertThat(run.await(Duration.ofSeconds(30)).note()).isEqualTo("ok");

        keys.shred("tp-4");

        assertThat(run.view().orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThatThrownBy(() -> run.await(Duration.ofSeconds(1))).isInstanceOf(PayloadShreddedException.class);
        assertThatThrownBy(() -> run.query("progress", Progress.class)).isInstanceOf(PayloadShreddedException.class);
    }
}
