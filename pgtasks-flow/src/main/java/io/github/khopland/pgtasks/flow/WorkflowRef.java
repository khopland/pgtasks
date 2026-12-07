package io.github.khopland.pgtasks.flow;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * A workflow's name and types, like a {@link io.github.khopland.pgtasks.TopicRef}: what starts,
 * finds and awaits its runs. The name is stored with every run, so keep it stable; its runs are
 * driven through the topic {@code flow.<name>}.
 *
 * @param name   lowercase letters, digits, {@code .}, {@code _} and {@code -}, starting with a letter
 * @param input  the type a run is started with
 * @param output the type a completed run returns
 */
public record WorkflowRef<I, O>(String name, Class<I> input, Class<O> output) {

    private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9._-]{0,99}");

    /** Checks the name and types. */
    public WorkflowRef {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(output, "output");
        if (!NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("A workflow's name is lowercase letters, digits, '.', '_' and '-', starting with a letter, "
                + "at most 100 characters: not '" + name + "'");
        }
    }

    /** A workflow by this name, started with an {@code I} and returning an {@code O}. */
    public static <I, O> WorkflowRef<I, O> of(String name, Class<I> input, Class<O> output) {
        return new WorkflowRef<>(name, input, output);
    }

    /** The name of the topic that drives this workflow's runs: {@code flow.<name>}. */
    public String topicName() {
        return "flow." + name;
    }

    @Override
    public String toString() {
        return name;
    }
}
