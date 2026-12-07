package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Consumer;

import org.jspecify.annotations.Nullable;

/**
 * A workflow with its code and options, as {@link Flows#register} makes it. With Spring, declare
 * one as a bean and the starter collects them into {@link Flows}.
 *
 * @param ref      the workflow's name and types
 * @param workflow its code
 * @param options  how its runs are driven
 */
public record WorkflowRegistration<I, O>(WorkflowRef<I, O> ref, Workflow<I, O> workflow, Options options) {

    /** Checks it has everything. */
    public WorkflowRegistration {
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(workflow, "workflow");
        Objects.requireNonNull(options, "options");
    }

    /** A registration with default options. */
    public static <I, O> WorkflowRegistration<I, O> of(WorkflowRef<I, O> ref, Workflow<I, O> workflow) {
        return new WorkflowRegistration<>(ref, workflow, Options.DEFAULT);
    }

    /** A registration with options set by {@code options}. */
    public static <I, O> WorkflowRegistration<I, O> of(WorkflowRef<I, O> ref, Workflow<I, O> workflow, Consumer<Options.Builder> options) {
        Options.Builder builder = new Options.Builder();
        options.accept(builder);
        return new WorkflowRegistration<>(ref, workflow, builder.build());
    }

    /**
     * How a workflow's runs are driven.
     *
     * @param concurrency how many of its runs one node activates at once
     * @param version     the workflow's version, stored with each run it starts
     * @param deadline    how long a run may take from its start before it is cancelled, or null for no limit
     * @param minRunVersion the oldest version of a run this node activates; older runs wait for a node that runs them
     */
    public record Options(int concurrency, int version, @Nullable Duration deadline, int minRunVersion) {

        /** Eight runs at once per node, version 1, no deadline, runs of every version. */
        public static final Options DEFAULT = new Options(8, 1, null, 1);

        /** Checks the values. */
        public Options {
            if (concurrency < 1) {
                throw new IllegalArgumentException("concurrency must be at least 1, not " + concurrency);
            }
            if (version < 1) {
                throw new IllegalArgumentException("version must be at least 1, not " + version);
            }
            if (minRunVersion < 1 || minRunVersion > version) {
                throw new IllegalArgumentException("minRunVersion must be from 1 to the version, " + version + ", not " + minRunVersion);
            }
            if (deadline != null && (deadline.isNegative() || deadline.isZero())) {
                throw new IllegalArgumentException("deadline must be positive, not " + deadline);
            }
        }

        /** Sets the options one by one. */
        public static final class Builder {
            private int concurrency = DEFAULT.concurrency();
            private int version = DEFAULT.version();
            private @Nullable Duration deadline;
            private int minRunVersion = DEFAULT.minRunVersion();

            Builder() {
            }

            /** How many of its runs one node activates at once. */
            public Builder concurrency(int concurrency) {
                this.concurrency = concurrency;
                return this;
            }

            /** The workflow's version, stored with each run it starts. */
            public Builder version(int version) {
                this.version = version;
                return this;
            }

            /**
             * How long a run may take from its start: one still unfinished then is cancelled, as by
             * {@link Flows#cancel}, whatever it is doing or waiting for.
             */
            public Builder deadline(Duration deadline) {
                this.deadline = Objects.requireNonNull(deadline, "deadline");
                return this;
            }

            /**
             * The oldest version of a run this node activates: for a deploy whose code no longer has
             * the branches older runs took ({@link Flow#version}). An older run is left waiting, and
             * looked at again each minute, by this node or one that still runs its version.
             */
            public Builder minRunVersion(int minRunVersion) {
                this.minRunVersion = minRunVersion;
                return this;
            }

            Options build() {
                return new Options(concurrency, version, deadline, minRunVersion);
            }
        }
    }
}
