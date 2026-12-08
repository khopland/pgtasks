package io.github.khopland.pgtasks.spring;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.function.BinaryOperator;
import java.util.function.Supplier;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.TaskFailedException;
import io.github.khopland.pgtasks.TaskWriter;
import io.github.khopland.pgtasks.Tasks;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskView;

import org.jspecify.annotations.Nullable;

/**
 * The {@code Tasks} bean. It finds the engine on first use instead of when it is injected, so a
 * service that pushes can be used by a handler: building the engine creates the configurers,
 * which create the handler and the service, and the service gets this bean without the engine
 * being built a second time.
 */
final class LazyTasks implements Tasks {

    private final Supplier<Tasks> tasks;

    LazyTasks(Supplier<Tasks> tasks) {
        this.tasks = tasks;
    }

    @Override
    public <T> List<Pushed> push(TopicRef<T> topic, Insertion insertion, List<Creation<T>> creations) {
        return tasks.get().push(topic, insertion, creations);
    }

    @Override
    public <T> List<Pushed> coalesce(TopicRef<T> topic, List<Creation<T>> creations) {
        return tasks.get().coalesce(topic, creations);
    }

    @Override
    public <T> List<Pushed> merge(TopicRef<T> topic, List<Creation<T>> creations, BinaryOperator<T> merger) {
        return tasks.get().merge(topic, creations, merger);
    }

    @Override
    public TaskWriter on(Connection connection) {
        return tasks.get().on(connection);
    }

    @Override
    public TaskWriter independently() {
        return tasks.get().independently();
    }

    @Override
    public <T> @Nullable String pushAndAwait(TopicRef<T> topic, Creation<T> creation, Duration timeout)
        throws TaskFailedException, TimeoutException, InterruptedException {
        return tasks.get().pushAndAwait(topic, creation, timeout);
    }

    @Override
    public CompletableFuture<TaskView> result(long taskId) {
        return tasks.get().result(taskId);
    }

    @Override
    public String toString() {
        return "Tasks (resolved on first use)";
    }
}
