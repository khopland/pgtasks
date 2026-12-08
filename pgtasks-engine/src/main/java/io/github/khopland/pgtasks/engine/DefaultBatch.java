package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;

import io.github.khopland.pgtasks.Batch;
import io.github.khopland.pgtasks.BatchResource;
import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Decisions;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Push;
import io.github.khopland.pgtasks.Task;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.Work;

import org.jspecify.annotations.Nullable;

final class DefaultBatch<T> implements Batch<T> {

    private final TopicRef<T> topic;
    private final List<Task<T>> tasks;
    private final Map<BatchResource<?>, Object> resources;
    /** Checks a staged push's target topic; see {@link DefaultTasks#checkTarget}. */
    private final Consumer<TopicRef<?>> targets;

    /** Each task's own observation, opened around its decider; see {@link TaskObserver.BatchObservation#task}. */
    private final Function<Task<?>, TaskObserver.TaskObservation> observations;

    /** What {@link #decide} and {@link #decideConcurrently} got to before the batch's deadline; see {@link #seal}. */
    private final Object progress = new Object();
    private final Set<Long> started = new HashSet<>();
    private final Map<Long, Decisions.Verdict> decided = new LinkedHashMap<>();
    private boolean sealed;

    /**
     * How far the deciders got when the batch ran out of time: the tasks they decided, and the
     * tasks whose decider started. The rest never ran.
     */
    record Progress(Map<Long, Decisions.Verdict> decided, Set<Long> started) {
    }

    /** Each task's state while the batch runs, by task id: its progress and an operator's request to stop. */
    private final Map<Long, RunningTask> runs;
    private final BatchDeadline deadline;
    /** Whether the whole batch is being cancelled: its deadline passed, or the node stops or is fenced. */
    private final BooleanSupplier batchCancelled;

    DefaultBatch(TopicRef<T> topic, List<Task<T>> tasks, Map<BatchResource<?>, Object> resources,
                 Consumer<TopicRef<?>> targets,
                 Function<Task<?>, TaskObserver.TaskObservation> observations,
                 Map<Long, RunningTask> runs, BatchDeadline deadline, BooleanSupplier batchCancelled) {
        this.topic = topic;
        this.tasks = List.copyOf(tasks);
        this.resources = resources;
        this.targets = targets;
        this.observations = observations;
        this.runs = runs;
        this.deadline = deadline;
        this.batchCancelled = batchCancelled;
    }

    @Override
    public Instant deadline() {
        return deadline.instant();
    }

    @Override
    public Instant extendDeadline(Duration atLeast) {
        return deadline.extend(atLeast);
    }

    @Override
    public void progress(Task<T> task, @Nullable Double fraction, @Nullable String message) {
        run(task).report(fraction, message);
    }

    @Override
    public boolean cancelRequested(Task<T> task) {
        return run(task).cancelRequested();
    }

    private RunningTask run(Task<?> task) {
        RunningTask run = runs.get(task.id());
        if (run == null) {
            throw new IllegalArgumentException("Task " + task.id() + " is not in this batch");
        }
        return run;
    }

    @Override
    public TopicRef<T> topic() {
        return topic;
    }

    @Override
    public List<Task<T>> tasks() {
        return tasks;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <R> R resource(BatchResource<R> resource) {
        if (!resources.containsKey(resource)) {
            throw new IllegalArgumentException("Resource " + resource + " is not registered for topic " + topic);
        }
        return (R) resources.get(resource);
    }

    @Override
    public Decisions decide(Decider<T> decider) {
        Decisions.Builder decisions = Decisions.builder();
        for (Task<T> task : tasks) {
            if (Thread.currentThread().isInterrupted()) {
                throw new CancellationException("Batch cancelled");
            }
            StagedWork<T> work = new StagedWork<>(task, targets, run(task), deadline);
            starting(task);
            Decision decision = decideOne(topic.name(), decider, work, observations.apply(task), batchCancelled);
            decided(task, decision, work.pushes);
            decisions.decide(task, decision, work.pushes);
        }
        return decisions.build();
    }

    private void starting(Task<T> task) {
        synchronized (progress) {
            if (!sealed) {
                started.add(task.id());
            }
        }
    }

    private void decided(Task<T> task, Decision decision, List<Push<?>> pushes) {
        synchronized (progress) {
            if (!sealed) {
                decided.put(task.id(), new Decisions.Verdict(task, decision, pushes));
            }
        }
    }

    /**
     * Stops recording and says how far the deciders got. Called at the batch's deadline, before
     * the handler is cancelled, so that what a decider makes of its cancellation, such as a
     * failure from an interrupted call, doesn't count as its decision.
     */
    Progress seal() {
        synchronized (progress) {
            sealed = true;
            return new Progress(Map.copyOf(decided), Set.copyOf(started));
        }
    }

    @Override
    public Decisions decideConcurrently(int parallelism, Decider<T> decider) {
        if (parallelism < 1) {
            throw new IllegalArgumentException("parallelism must be at least 1");
        }
        List<StagedWork<T>> works = tasks.stream().map(task -> new StagedWork<>(task, targets, run(task), deadline)).toList();
        Semaphore running = new Semaphore(parallelism);
        ExecutorService executor = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("pgtasks-" + topic.name() + "-task-", 0).factory());
        try {
            List<Future<Decision>> futures = new ArrayList<>(works.size());
            for (StagedWork<T> work : works) {
                running.acquire();
                futures.add(executor.submit(() -> {
                    try {
                        starting(work.task);
                        Decision decision = decideOne(topic.name(), decider, work, observations.apply(work.task), batchCancelled);
                        decided(work.task, decision, work.pushes);
                        return decision;
                    } finally {
                        running.release();
                    }
                }));
            }
            Decisions.Builder decisions = Decisions.builder();
            for (int index = 0; index < works.size(); index++) {
                StagedWork<T> work = works.get(index);
                Decision decision;
                try {
                    decision = futures.get(index).get();
                } catch (ExecutionException e) {
                    // decideOne turns everything else into a decision: only a cancellation or a
                    // VirtualMachineError gets here, and the batch records the latter, then rethrows it.
                    if (e.getCause() instanceof VirtualMachineError fatal) {
                        throw fatal;
                    }
                    throw new CancellationException("Batch cancelled");
                }
                decisions.decide(work.task, decision, work.pushes);
            }
            return decisions.build();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Batch cancelled");
        } finally {
            // Cancels what still runs when the batch is cancelled, and waits until it has ended:
            // a decider that ignores cancellation keeps the batch, and so its claims, until it
            // returns, so the task isn't retried while the old decider still runs.
            executor.shutdownNow();
            executor.close();
        }
    }

    /**
     * One task's decision: an exception or Error from the decider fails only this task. The task's
     * observation is current while the decider runs, and is closed when it returns. A task an
     * operator asked to stop while its decider ran is cancelled however the decider ended, and the
     * interrupt the request sent is cleared, unless the whole batch is being cancelled too.
     */
    private static <T> Decision decideOne(String topic, Decider<T> decider, StagedWork<T> work, TaskObserver.TaskObservation observation,
                                          BooleanSupplier batchCancelled) {
        @Nullable Decision decision = null;
        @Nullable Throwable failure = null;
        work.run.deciding(Thread.currentThread());
        try (TaskObserver.Scope ignored = observation.open()) {
            // Each task's own thread under decideConcurrently: marked as a handler's too.
            decision = Objects.requireNonNull(HandlerThread.run(topic, () -> decider.decide(work)), "decider returned null");
        } catch (Throwable e) {
            failure = e;
        }
        boolean cancelRequested = work.run.end();
        try {
            if (failure instanceof VirtualMachineError fatal) {
                observation.error(fatal);
                throw fatal;
            }
            if (cancelRequested) {
                // The request's interrupt, which nothing else should see; the batch's own stays.
                Thread.interrupted();
                if (!batchCancelled.getAsBoolean()) {
                    return Decision.cancelled(RunningTask.CANCELLED);
                }
                Thread.currentThread().interrupt();
            }
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
                throw new CancellationException("Batch cancelled");
            }
            if (failure != null) {
                // An Error, such as NoClassDefFoundError, fails the task like an exception does.
                observation.error(failure);
                return Decision.failed(failure);
            }
            return Objects.requireNonNull(decision);
        } finally {
            observation.close();
        }
    }

    private static final class StagedWork<T> implements Work<T> {

        private final Task<T> task;
        private final Consumer<TopicRef<?>> targets;
        private final RunningTask run;
        private final BatchDeadline deadline;
        private final List<Push<?>> pushes = new ArrayList<>();

        StagedWork(Task<T> task, Consumer<TopicRef<?>> targets, RunningTask run, BatchDeadline deadline) {
            this.task = task;
            this.targets = targets;
            this.run = run;
            this.deadline = deadline;
        }

        @Override
        public void progress(double fraction, @Nullable String message) {
            run.report(fraction, message);
        }

        @Override
        public void progress(String message) {
            run.report(null, Objects.requireNonNull(message, "message"));
        }

        @Override
        public boolean cancelRequested() {
            return run.cancelRequested();
        }

        @Override
        public Instant deadline() {
            return deadline.instant();
        }

        @Override
        public Instant extendDeadline(Duration atLeast) {
            return deadline.extend(atLeast);
        }

        @Override
        public Task<T> task() {
            return task;
        }

        @Override
        public <C> void push(TopicRef<C> topic, Insertion insertion, Creation<C> creation) {
            Push<C> push = new Push<>(topic, insertion, creation);
            targets.accept(topic);
            pushes.add(push);
        }

    }
}
