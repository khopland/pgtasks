package io.github.khopland.pgtasks.benchmark;

import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.flow.Flow;
import io.github.khopland.pgtasks.flow.Flows;
import io.github.khopland.pgtasks.flow.SignalRef;
import io.github.khopland.pgtasks.flow.Workflow;
import io.github.khopland.pgtasks.flow.WorkflowRef;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Workflows ({@code pgtasks-flow}) under steady load and repeated trouble, on several nodes, to show
 * that no run is lost or stuck, that {@code transact} steps commit exactly once and {@code call}
 * steps reach their partner with one key however often they run, that signals are neither lost nor
 * consumed twice, and how long runs, wakes and signals take.
 *
 * <p>Each order run reserves in a {@code transact} step (a row in {@code soak_effect}), charges in a
 * {@code call} step, sleeps 0.2 to 1.2 s, and then: every 4th awaits a signal sent about a second
 * after it started, every 10th runs a child that ships (another {@code transact} row), and every
 * 20th runs two branches with {@code all}. Every {@code benchmark.flow.chaos-every} one of these
 * happens, in turn: a node is killed (network cut, backends terminated, replaced after twice the
 * expiry), a node freezes past its expiry and comes back (its writes must be fenced), every
 * backend is terminated, and every node is replaced, one at a time.
 *
 * <p>Every minute it writes runs started and finished, unfinished runs, activations, the time from
 * start to end and from signal to wake, the journal's size, and dead letters to
 * {@code target/flow-soak-results.md}. At the end the producer stops, the runs finish, and it
 * checks the invariants above.
 * <pre>
 * mvn -Pbenchmark -pl pgtasks-benchmark -am test -Dtest=FlowSoakBenchmark -Dsurefire.failIfNoSpecifiedTests=false -Dbenchmark.flow.soak=30m
 * mvn -Pbenchmark -pl pgtasks-benchmark -am test -Dtest=FlowSoakBenchmark -Dsurefire.failIfNoSpecifiedTests=false -Dbenchmark.flow.sleepers=100000
 * </pre>
 * System properties: {@code benchmark.flow.soak} (how long to load; without it that test is
 * skipped), {@code benchmark.flow.rate} (runs a second, default 20), {@code benchmark.flow.nodes}
 * (default 3), {@code benchmark.flow.chaos-every} (default 2m), {@code benchmark.flow.drain}
 * (default 10m); {@code benchmark.flow.sleepers} (how many runs sleep until the same instant, for
 * the wake-up test) and {@code benchmark.data-directory}.
 */
class FlowSoakBenchmark {

    private static final Duration LENGTH = duration(System.getProperty("benchmark.flow.soak", "10m"));
    private static final int RATE = Integer.getInteger("benchmark.flow.rate", 20);
    private static final int NODES = Integer.getInteger("benchmark.flow.nodes", 3);
    private static final Duration CHAOS_EVERY = duration(System.getProperty("benchmark.flow.chaos-every", "2m"));
    private static final Duration DRAIN = duration(System.getProperty("benchmark.flow.drain", "10m"));
    private static final Duration HEARTBEAT = Duration.ofSeconds(1);
    private static final Duration EXPIRY = Duration.ofSeconds(10);
    private static final List<String> EVENTS = List.of("kill", "freeze", "backends", "rolling");

    static final WorkflowRef<String, String> ORDER = WorkflowRef.of("soak-order", String.class, String.class);
    static final WorkflowRef<String, String> SHIP = WorkflowRef.of("soak-ship", String.class, String.class);
    static final WorkflowRef<String, String> SLEEPER = WorkflowRef.of("soak-sleeper", String.class, String.class);
    static final SignalRef<String> GO = SignalRef.of("go", String.class);

    private final List<Node> nodes = new CopyOnWriteArrayList<>();
    private final AtomicInteger generation = new AtomicInteger();
    private final AtomicLong generated = new AtomicLong();
    private final AtomicLong startFailures = new AtomicLong();
    private final AtomicLong signalFailures = new AtomicLong();
    /** Partner calls by idempotency key: how many times each was made. */
    private final Map<String, AtomicInteger> charges = new ConcurrentHashMap<>();
    /** When each awaited signal was sent, and how long it took the run to see it. */
    private final Map<String, Instant> signalledAt = new ConcurrentHashMap<>();
    private final Set<String> signalSeen = ConcurrentHashMap.newKeySet();
    private final ConcurrentLinkedQueue<Long> signalLatencies = new ConcurrentLinkedQueue<>();
    /** Keys to start or signal again: a push whose commit was lost is pushed again, which is safe for both. */
    private final ConcurrentLinkedQueue<String> toStart = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<Pending> toSignal = new ConcurrentLinkedQueue<>();
    private final List<String> eventsThisMinute = new CopyOnWriteArrayList<>();
    private volatile boolean producing = true;
    private String jdbcUrl = "";
    private HikariDataSource admin;

    private record Node(String name, ChaosPool pool, TaskEngine engine, Flows flows) {
    }

    private record Pending(String key, Instant due) {
    }

    @Test
    @EnabledIfSystemProperty(named = "benchmark.flow.soak", matches = ".+")
    void workflows_survive_a_long_run_with_trouble() throws Exception {
        try (EmbeddedPostgres postgres = postgres().start();
             PrintWriter results = new PrintWriter(Files.newBufferedWriter(target().resolve("flow-soak-results.md")), true)) {
            jdbcUrl = postgres.getJdbcUrl("postgres", "postgres");
            admin = pool("flow-admin", 4);
            execute("CREATE TABLE soak_effect (run_key text NOT NULL, step text NOT NULL)");
            soak(results);
        } finally {
            if (admin != null) {
                admin.close();
            }
        }
    }

    // --- the workflows ------------------------------------------------------------------------

    private Workflow<String, String> order() {
        return (flow, key) -> {
            int n = Integer.parseInt(key.substring(key.indexOf('-') + 1));
            flow.transact("reserve", connection -> effect(connection, key, "reserve"));
            flow.call("charge", idempotencyKey -> "charge " + charges.computeIfAbsent(idempotencyKey, k -> new AtomicInteger()).incrementAndGet());
            flow.sleep(Duration.ofMillis(200 + n % 1000));
            if (n % 4 == 0) {
                String go = flow.await(GO, Duration.ofMinutes(10)).orElse("timed out");
                flow.step("signalled", () -> {
                    Instant sent = signalledAt.get(key);
                    if (sent != null && signalSeen.add(key)) {
                        signalLatencies.add(Duration.between(sent, Instant.now()).toMillis());
                    }
                    return go;
                });
            }
            if (n % 10 == 0) {
                flow.child(SHIP, key, key);
            }
            if (n % 20 == 0) {
                List<Flow.Branch<String>> branches = List.of(() -> flow.step("pick", () -> "picked"), () -> flow.step("pack", () -> "packed"));
                flow.all(branches);
            }
            return "done";
        };
    }

    private Workflow<String, String> ship() {
        return (flow, key) -> {
            flow.step("label", () -> "label-" + key);
            return flow.transact("ship", connection -> effect(connection, key, "ship"));
        };
    }

    private static String effect(Connection connection, String key, String step) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("INSERT INTO soak_effect (run_key, step) VALUES (?, ?)")) {
            statement.setString(1, key);
            statement.setString(2, step);
            statement.executeUpdate();
        }
        return step;
    }

    // --- the soak -----------------------------------------------------------------------------

    private void soak(PrintWriter results) throws Exception {
        results.printf(Locale.ROOT, "# Workflow soak%n%nStarted %s. %s of load at %d runs/s on %d nodes, trouble every %s (%s in turn), "
                + "heartbeat %s, expiry %s. Java %s.%n%n", Instant.now(), LENGTH, RATE, NODES, CHAOS_EVERY, String.join(", ", EVENTS),
            HEARTBEAT, EXPIRY, Runtime.version());
        results.println("| min | runs | finished | unfinished | activations | run p50 ms | run p99 ms | signal p50 ms | signal p99 ms "
            + "| events | dead letters | queue | events |");
        results.println("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|");
        for (int index = 0; index < NODES; index++) {
            nodes.add(startNode());
        }
        Thread producer = Thread.ofPlatform().name("flow-producer").start(this::produce);
        Thread signaller = Thread.ofPlatform().name("flow-signaller").start(this::signal);
        Thread chaos = Thread.ofPlatform().name("flow-chaos").start(this::chaos);
        long started = System.nanoTime();
        Instant minuteStart = Instant.now();
        int minute = 0;
        while (System.nanoTime() - started < LENGTH.toNanos()) {
            Thread.sleep(Math.min(60_000, Math.max(1, (LENGTH.toNanos() - (System.nanoTime() - started)) / 1_000_000)));
            minute++;
            Instant now = Instant.now();
            sample(results, Integer.toString(minute), minuteStart, now);
            minuteStart = now;
        }
        producing = false;
        chaos.interrupt();
        producer.join();
        chaos.join();
        nodes.forEach(node -> node.pool.restore());
        while (!toStart.isEmpty()) {
            startPending();
        }
        long drainStarted = System.nanoTime();
        while ((count("SELECT count(*) FROM pgtasks.flow_run WHERE finished_at IS NULL") > 0 || !toSignal.isEmpty())
            && System.nanoTime() - drainStarted < DRAIN.toNanos()) {
            Thread.sleep(1_000);
        }
        Duration drained = Duration.ofNanos(System.nanoTime() - drainStarted);
        signaller.interrupt();
        signaller.join();
        sample(results, "drain", minuteStart, Instant.now());
        for (Node node : nodes) {
            node.engine.stop(Duration.ofSeconds(30));
            node.pool.close();
        }
        check(results, drained);
    }

    private Node startNode() {
        String name = "flow-node-" + generation.incrementAndGet();
        ChaosPool pool = new ChaosPool(pool(name, 16), name, admin);
        Flows flows = Flows.of(Flows.register(ORDER, order(), options -> options.concurrency(16)), Flows.register(SHIP, ship()));
        TaskEngine engine = TaskEngine.builder().dataSource(pool).node(name).heartbeat(HEARTBEAT, EXPIRY)
            .globals(globals -> globals.housekeeping(housekeeping -> housekeeping.expiries(1_000, Duration.ofSeconds(1))))
            .extension(flows).build().start();
        return new Node(name, pool, engine, flows);
    }

    private Node anyUp() {
        while (true) {
            List<Node> up = nodes.stream().filter(node -> node.pool.healthy()).toList();
            if (!up.isEmpty()) {
                return up.get(ThreadLocalRandom.current().nextInt(up.size()));
            }
            sleep(Duration.ofMillis(100));
        }
    }

    private void produce() {
        int perTick = Math.max(1, RATE / 10);
        while (producing) {
            long tick = System.nanoTime();
            for (int index = 0; index < perTick; index++) {
                toStart.add("o-" + generated.getAndIncrement());
            }
            startPending();
            sleep(Duration.ofNanos(Duration.ofMillis(100).toNanos() - (System.nanoTime() - tick)));
        }
    }

    private void startPending() {
        for (String key = toStart.poll(); key != null; key = toStart.poll()) {
            try {
                anyUp().flows.independently().start(ORDER, key, key);
                int n = Integer.parseInt(key.substring(2));
                if (n % 4 == 0) {
                    toSignal.add(new Pending(key, Instant.now().plusSeconds(1)));
                }
            } catch (RuntimeException e) {
                // Lost or not, starting the key again is safe: an existing run is returned.
                startFailures.incrementAndGet();
                toStart.add(key);
                return;
            }
        }
    }

    private void signal() {
        while (!Thread.currentThread().isInterrupted()) {
            Pending pending = toSignal.peek();
            if (pending == null || pending.due.isAfter(Instant.now())) {
                sleep(Duration.ofMillis(50));
                continue;
            }
            toSignal.poll();
            try {
                signalledAt.putIfAbsent(pending.key, Instant.now());
                anyUp().flows.independently().signal(ORDER, pending.key, GO, "go", "go-" + pending.key);
            } catch (RuntimeException e) {
                // Sent again with the same dedup key, so it counts once either way.
                signalFailures.incrementAndGet();
                toSignal.add(new Pending(pending.key, Instant.now().plusMillis(500)));
            }
        }
    }

    private void chaos() {
        int turn = 0;
        try {
            while (producing) {
                Thread.sleep(CHAOS_EVERY);
                String event = EVENTS.get(turn++ % EVENTS.size());
                eventsThisMinute.add(event);
                switch (event) {
                    case "kill" -> {
                        Node node = nodes.getFirst();
                        nodes.remove(node);
                        node.pool.cut();
                        Thread.ofPlatform().name("flow-reap-" + node.name).start(() -> {
                            node.engine.stop(Duration.ZERO);
                            node.pool.close();
                        });
                        Thread.sleep(EXPIRY.multipliedBy(2));
                        nodes.add(startNode());
                    }
                    case "freeze" -> {
                        Node node = nodes.get(ThreadLocalRandom.current().nextInt(nodes.size()));
                        node.pool.freeze();
                        Thread.sleep(EXPIRY.multipliedBy(2));
                        node.pool.restore();
                    }
                    case "backends" -> nodes.forEach(node -> node.pool.terminate());
                    case "rolling" -> {
                        for (Node node : List.copyOf(nodes)) {
                            nodes.remove(node);
                            node.engine.stop(Duration.ofSeconds(30));
                            node.pool.close();
                            nodes.add(startNode());
                            Thread.sleep(5_000);
                        }
                    }
                    default -> throw new IllegalStateException(event);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // --- measuring and checking ---------------------------------------------------------------

    private void sample(PrintWriter results, String minute, Instant from, Instant to) throws SQLException {
        long runs = count("SELECT count(*) FROM pgtasks.flow_run");
        long finished = count("SELECT count(*) FROM pgtasks.flow_run WHERE finished_at >= '" + from + "' AND finished_at < '" + to + "'");
        long unfinished = count("SELECT count(*) FROM pgtasks.flow_run WHERE finished_at IS NULL");
        long activations = count("SELECT coalesce(sum(activation), 0) FROM pgtasks.flow_run");
        long[] durations = longs("SELECT (extract(epoch FROM finished_at - created_at) * 1000)::bigint FROM pgtasks.flow_run WHERE workflow = '"
            + ORDER.name() + "' AND finished_at >= '" + from + "' AND finished_at < '" + to + "' ORDER BY 1");
        long[] signals = drainSorted(signalLatencies);
        long events = count("SELECT count(*) FROM pgtasks.flow_event");
        long dead = count("SELECT count(*) FROM pgtasks.queue WHERE state = 'dead_letter'");
        long queue = count("SELECT count(*) FROM pgtasks.queue");
        List<String> happened = new ArrayList<>(eventsThisMinute);
        eventsThisMinute.clear();
        results.printf(Locale.ROOT, "| %s | %,d | %,d | %,d | %,d | %d | %d | %d | %d | %,d | %,d | %,d | %s |%n", minute, runs, finished,
            unfinished, activations, percentile(durations, 0.5), percentile(durations, 0.99), percentile(signals, 0.5),
            percentile(signals, 0.99), events, dead, queue, String.join(", ", happened));
    }

    private void check(PrintWriter results, Duration drained) throws SQLException {
        long orders = generated.get();
        Map<String, Long> statuses = new LinkedHashMap<>();
        try (Connection connection = admin.getConnection();
             PreparedStatement statement = connection.prepareStatement("SELECT workflow || ' ' || status, count(*) FROM pgtasks.flow_run GROUP BY 1 ORDER BY 1");
             ResultSet rows = statement.executeQuery()) {
            while (rows.next()) {
                statuses.put(rows.getString(1), rows.getLong(2));
            }
        }
        long reserves = count("SELECT count(*) FROM soak_effect WHERE step = 'reserve'");
        long distinctReserves = count("SELECT count(DISTINCT run_key) FROM soak_effect WHERE step = 'reserve'");
        long ships = count("SELECT count(*) FROM soak_effect WHERE step = 'ship'");
        long timeouts = count("SELECT count(*) FROM pgtasks.flow_event WHERE kind = 'timeout'");
        long pendingSignals = count("SELECT count(*) FROM pgtasks.flow_signal WHERE consumed_seq IS NULL");
        long calls = charges.values().stream().mapToLong(AtomicInteger::get).sum();
        long expectedShips = (orders + 9) / 10;
        results.printf(Locale.ROOT, "%nDrained in %s. %,d orders, %,d starts and %,d signals pushed again after a failure. Runs by status: %s. "
                + "Reserve rows %,d (%,d runs), ship rows %,d (expected %,d), charge keys %,d, calls %,d, await timeouts %,d, "
                + "unconsumed signals %,d.%n", drained, orders, startFailures.get(), signalFailures.get(), statuses, reserves, distinctReserves,
            ships, expectedShips, charges.size(), calls, timeouts, pendingSignals);
        assertThat(statuses).as("every run completed").containsOnlyKeys(ORDER.name() + " completed", SHIP.name() + " completed");
        assertThat(statuses.get(ORDER.name() + " completed")).as("one run per order").isEqualTo(orders);
        assertThat(statuses.get(SHIP.name() + " completed")).as("one child per tenth order").isEqualTo(expectedShips);
        assertThat(reserves).as("transact commits exactly once").isEqualTo(orders).isEqualTo(distinctReserves);
        assertThat(ships).as("the child's transact commits exactly once").isEqualTo(expectedShips);
        assertThat((long) charges.size()).as("one idempotency key per order").isEqualTo(orders);
        assertThat(timeouts).as("no signal lost").isZero();
        assertThat(pendingSignals).as("no signal consumed twice or left over").isZero();
        // A signal that comes during an activation which then waits for a time leaves that wait's
        // driver task scheduled: it is filtered once due. Nothing else may be left.
        assertThat(count("SELECT count(*) FROM pgtasks.queue WHERE state <> 'scheduled'")).as("no driver task left but scheduled ones").isZero();
    }

    // --- throughput and replay ---------------------------------------------------------------

    /**
     * {@code benchmark.flow.throughput} runs of a 5-step workflow with no waits on
     * {@code benchmark.flow.nodes} nodes: runs a second, and the time per checkpoint. Then one run
     * journals 1,000 steps and sleeps, and the activation that wakes it replays them: how long that
     * replay takes.
     */
    @Test
    @EnabledIfSystemProperty(named = "benchmark.flow.throughput", matches = "\\d+")
    void runs_a_second_and_replay() throws Exception {
        int runs = Integer.getInteger("benchmark.flow.throughput");
        WorkflowRef<String, String> five = WorkflowRef.of("five", String.class, String.class);
        WorkflowRef<String, String> long_ = WorkflowRef.of("long", String.class, String.class);
        AtomicLong replayStarted = new AtomicLong();
        AtomicLong replayEnded = new AtomicLong();
        try (EmbeddedPostgres postgres = postgres().start();
             PrintWriter results = new PrintWriter(Files.newBufferedWriter(target().resolve("flow-throughput-results.md")), true)) {
            jdbcUrl = postgres.getJdbcUrl("postgres", "postgres");
            admin = pool("flow-admin", 4);
            List<TaskEngine> engines = new ArrayList<>();
            List<Flows> all = new ArrayList<>();
            for (int index = 0; index < NODES; index++) {
                Flows flows = Flows.of(
                    Flows.register(five, (flow, input) -> {
                        for (int step = 1; step <= 5; step++) {
                            int n = step;
                            flow.step("step " + n, () -> input + n);
                        }
                        return "done";
                    }, options -> options.concurrency(32)),
                    Flows.register(long_, (flow, input) -> {
                        for (int step = 1; step <= 1_000; step++) {
                            int n = step;
                            flow.step("step " + n, () -> "r" + n);
                        }
                        flow.sleep(Duration.ofSeconds(1));
                        // Only the waking activation gets here: it replayed the 1,000 steps and the sleep.
                        replayEnded.compareAndSet(0, System.nanoTime());
                        return "done";
                    }));
                flows.listener(new io.github.khopland.pgtasks.flow.FlowListener() {
                    @Override
                    public void activated(io.github.khopland.pgtasks.flow.RunView run, int replayed) {
                        if (replayed >= 1_000) {
                            replayStarted.compareAndSet(0, System.nanoTime());
                        }
                    }
                });
                all.add(flows);
                engines.add(TaskEngine.builder().dataSource(pool("flow-tp-" + index, 40)).node("tp-" + index).extension(flows).build().start());
            }
            long started = System.nanoTime();
            Flows flows = all.getFirst();
            for (int from = 0; from < runs; from += 500) {
                try (Connection connection = admin.getConnection()) {
                    connection.setAutoCommit(false);
                    for (int index = from; index < Math.min(runs, from + 500); index++) {
                        flows.on(connection).start(five, "r-" + index, "x");
                    }
                    connection.commit();
                }
            }
            while (count("SELECT count(*) FROM pgtasks.flow_run WHERE finished_at IS NULL") > 0) {
                Thread.sleep(100);
            }
            Duration took = Duration.ofNanos(System.nanoTime() - started);
            double perSecond = runs / (took.toNanos() / 1e9);
            long[] checkpoints = longs("SELECT (extract(epoch FROM e.finished_at - lag(e.finished_at) OVER (PARTITION BY e.run_id ORDER BY e.ordinal)) * 1000000)::bigint"
                + " FROM pgtasks.flow_event e ORDER BY 1 NULLS FIRST");
            long[] gaps = Arrays.stream(checkpoints).filter(value -> value > 0).sorted().toArray();

            flows.independently().start(long_, "long", "x");
            while (count("SELECT count(*) FROM pgtasks.flow_run WHERE workflow = 'long' AND finished_at IS NULL") > 0
                || count("SELECT count(*) FROM pgtasks.flow_run WHERE workflow = 'long'") == 0) {
                Thread.sleep(100);
            }
            results.printf(Locale.ROOT, "# Throughput and replay%n%n%,d runs of a 5-step workflow with no waits on %d nodes (started 500 to a "
                    + "transaction): %s, %.0f runs/s, %.0f checkpoints/s. Time between a run's checkpoints: p50 %.1f ms, p99 %.1f ms. "
                    + "A 1,000-step journal: the activation that woke it was past the sleep %.1f ms after it began replaying. Java %s.%n",
                runs, NODES, took, perSecond, perSecond * 5, percentile(gaps, 0.5) / 1000.0, percentile(gaps, 0.99) / 1000.0,
                (replayEnded.get() - replayStarted.get()) / 1e6, Runtime.version());
            engines.forEach(engine -> engine.stop(Duration.ofSeconds(10)));
        } finally {
            if (admin != null) {
                admin.close();
            }
        }
    }

    // --- wake-ups -----------------------------------------------------------------------------

    /**
     * How late {@code benchmark.flow.sleepers} runs that sleep until the same instant wake, on
     * {@code benchmark.flow.nodes} nodes: the time from that instant to each run's end.
     */
    @Test
    @EnabledIfSystemProperty(named = "benchmark.flow.sleepers", matches = "\\d+")
    void sleeping_runs_wake_on_time() throws Exception {
        int sleepers = Integer.getInteger("benchmark.flow.sleepers");
        try (EmbeddedPostgres postgres = postgres().start();
             PrintWriter results = new PrintWriter(Files.newBufferedWriter(target().resolve("flow-sleepers-results.md")), true)) {
            jdbcUrl = postgres.getJdbcUrl("postgres", "postgres");
            admin = pool("flow-admin", 4);
            List<TaskEngine> engines = new ArrayList<>();
            List<Flows> all = new ArrayList<>();
            for (int index = 0; index < NODES; index++) {
                Flows flows = Flows.of(Flows.register(SLEEPER, (flow, until) -> {
                    flow.sleepUntil(Instant.parse(until));
                    return "awake";
                }, options -> options.concurrency(32)));
                all.add(flows);
                engines.add(TaskEngine.builder().dataSource(pool("flow-sleeper-" + index, 40)).node("sleeper-" + index).extension(flows)
                    .build().start());
            }
            long startedAt = System.nanoTime();
            Instant until = Instant.now().plusSeconds(Math.max(60, sleepers / 500));
            Flows flows = all.getFirst();
            for (int from = 0; from < sleepers; from += 1_000) {
                try (Connection connection = admin.getConnection()) {
                    connection.setAutoCommit(false);
                    for (int index = from; index < Math.min(sleepers, from + 1_000); index++) {
                        flows.on(connection).start(SLEEPER, "s-" + index, until.toString());
                    }
                    connection.commit();
                }
            }
            Duration startTook = Duration.ofNanos(System.nanoTime() - startedAt);
            while (count("SELECT count(*) FROM pgtasks.flow_run WHERE status = 'pending'") > 0) {
                Thread.sleep(500);
            }
            Duration asleep = Duration.ofNanos(System.nanoTime() - startedAt);
            assertThat(Instant.now()).as("every run went to sleep before the instant").isBefore(until);
            while (count("SELECT count(*) FROM pgtasks.flow_run WHERE finished_at IS NULL") > 0) {
                Thread.sleep(500);
            }
            long[] late = longs("SELECT (extract(epoch FROM finished_at - '" + until + "'::timestamptz) * 1000)::bigint FROM pgtasks.flow_run ORDER BY 1");
            results.printf(Locale.ROOT, "# Sleeping runs%n%n%,d runs on %d nodes, started in %s (1,000 to a transaction), all asleep after %s. "
                    + "Woken after %s: p50 %d ms, p90 %d ms, p99 %d ms, last %d ms late. Java %s.%n", sleepers, NODES, startTook, asleep, until,
                percentile(late, 0.5), percentile(late, 0.9), percentile(late, 0.99), late[late.length - 1], Runtime.version());
            assertThat(late[0]).as("none woke early").isGreaterThanOrEqualTo(0);
            engines.forEach(engine -> engine.stop(Duration.ofSeconds(10)));
        } finally {
            if (admin != null) {
                admin.close();
            }
        }
    }

    // --- helpers ------------------------------------------------------------------------------

    private static EmbeddedPostgres.Builder postgres() {
        EmbeddedPostgres.Builder builder = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "on")
            .setServerConfig("synchronous_commit", "on")
            .setServerConfig("max_connections", "300")
            .setServerConfig("shared_buffers", System.getProperty("benchmark.shared-buffers", "512MB"))
            .setServerConfig("max_wal_size", "4GB");
        String directory = System.getProperty("benchmark.data-directory");
        if (directory != null) {
            builder.setDataDirectory(Path.of(directory)).setCleanDataDirectory(true);
        }
        return builder;
    }

    private static Path target() throws java.io.IOException {
        Path target = Path.of("target");
        Files.createDirectories(target);
        return target;
    }

    private HikariDataSource pool(String name, int size) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setMaximumPoolSize(size);
        config.setMinimumIdle(0);
        config.setConnectionTimeout(2_000);
        config.setPoolName(name);
        config.addDataSourceProperty("ApplicationName", name);
        return new HikariDataSource(config);
    }

    private void execute(String sql) throws SQLException {
        try (Connection connection = admin.getConnection(); PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.execute();
        }
    }

    private long count(String sql) throws SQLException {
        try (Connection connection = admin.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet rows = statement.executeQuery()) {
            rows.next();
            return rows.getLong(1);
        }
    }

    private long[] longs(String sql) throws SQLException {
        List<Long> values = new ArrayList<>();
        try (Connection connection = admin.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet rows = statement.executeQuery()) {
            while (rows.next()) {
                values.add(rows.getLong(1));
            }
        }
        return values.stream().mapToLong(Long::longValue).toArray();
    }

    private static long[] drainSorted(ConcurrentLinkedQueue<Long> queue) {
        List<Long> values = new ArrayList<>();
        for (Long value = queue.poll(); value != null; value = queue.poll()) {
            values.add(value);
        }
        long[] sorted = values.stream().mapToLong(Long::longValue).toArray();
        Arrays.sort(sorted);
        return sorted;
    }

    private static long percentile(long[] sorted, double fraction) {
        return sorted.length == 0 ? 0 : sorted[Math.min(sorted.length - 1, (int) Math.ceil(fraction * sorted.length) - 1)];
    }

    private static void sleep(Duration duration) {
        if (duration.isNegative() || duration.isZero()) {
            return;
        }
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Duration duration(String text) {
        String trimmed = text.trim();
        long amount = Long.parseLong(trimmed.substring(0, trimmed.length() - 1));
        return switch (trimmed.charAt(trimmed.length() - 1)) {
            case 's' -> Duration.ofSeconds(amount);
            case 'm' -> Duration.ofMinutes(amount);
            case 'h' -> Duration.ofHours(amount);
            default -> throw new IllegalArgumentException("Not a duration: " + text + "; write it like 90s, 60m or 24h");
        };
    }
}
