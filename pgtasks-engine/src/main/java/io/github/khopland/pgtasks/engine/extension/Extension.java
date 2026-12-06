package io.github.khopland.pgtasks.engine.extension;

import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;

import io.github.khopland.pgtasks.engine.TaskEngineBuilder;
import io.github.khopland.pgtasks.engine.TaskRegistry;

/**
 * A feature added to the engine from outside its core, through the hooks of
 * {@link ExtensionContext}. Register one with {@link TaskEngineBuilder#extension}, or, with
 * Spring, as a bean. Each is installed once per engine, when the engine is built, before it is
 * prepared or started.
 *
 * <p>One instance may be installed in several engines, such as one per test or several nodes of a
 * {@code TaskTester} on one store: {@link #install} is called once for each, with that engine's
 * context. Keep what belongs to one engine in what {@code install} creates, not in the instance's
 * own fields. Two extensions with the same {@link #name()} can't be installed in one engine, since
 * installing a feature twice usually means it counts twice.
 */
public interface Extension {

    /**
     * Stable identifier for this extension: used in logs, errors, operator views, leader job
     * leases ({@code <name>/<job>}), and as the permanent namespace in {@code pgtasks.extension_data}
     * ({@link ExtensionContext#data()}). Unique per engine.
     *
     * <p>Defaults to the class's simple name. Any extension that stores persistent data in
     * {@link ExtensionData} or runs leader jobs should override this method to return an explicit,
     * stable identifier so renaming the class cannot orphan stored state or collide with another
     * extension sharing the same simple class name.
     */
    default String name() {
        return getClass().getSimpleName();
    }

    /** The per-topic settings it adds, so they get defaults and overrides; see {@link SettingKey}. */
    default List<SettingKey<?>> settings() {
        return List.of();
    }

    /**
     * The engine-wide settings it adds, such as how often it looks for work: set in code with
     * {@link TaskEngineBuilder#set}, overridden as {@code extensions.<name>} (in Spring,
     * {@code pgtasks.extensions.<name>}), and read with {@link ExtensionContext#setting}.
     */
    default List<SettingKey<?>> engineSettings() {
        return List.of();
    }

    /** Registers the extension's hooks. Called once per engine, while the engine is built. */
    void install(ExtensionContext context);

    /**
     * The topics the extension handles itself, such as the poll topic of a feed reader: registered
     * as a configurer's are, as a module named after the extension, in every engine it is installed
     * in, so their settings take defaults and overrides like any topic's. Called once per engine,
     * while it is built, before {@link #install}.
     *
     * <p>The handlers can't reach the engine's context yet while this runs: {@code context} gives
     * it once the extension is installed, which is before any handler runs. Keep the handlers that
     * use it in what this creates, so each engine's handlers get that engine's context.
     */
    default void topics(TaskRegistry tasks, Supplier<ExtensionContext> context) {
    }

    /**
     * A small extension from a name and what it installs, such as a single hook:
     * {@code Extension.of("audit", context -> context.batchListener(audit::record))}.
     */
    static Extension of(String name, Consumer<ExtensionContext> install) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(install, "install");
        return new Extension() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public void install(ExtensionContext context) {
                install.accept(context);
            }

            @Override
            public String toString() {
                return name;
            }
        };
    }
}
