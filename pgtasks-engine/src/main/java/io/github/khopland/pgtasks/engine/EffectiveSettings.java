package io.github.khopland.pgtasks.engine;

import java.util.Map;

/**
 * A topic's settings as the engine runs them, and where each value came from: the built-in
 * defaults, the global defaults, the module's defaults, the topic's own options, or an override.
 *
 * @param topic    the topic's name
 * @param module   the configurer that registered the topic
 * @param settings each setting's value and where it came from, by key, such as {@code batch-size}
 */
public record EffectiveSettings(String topic, String module, Map<String, Setting> settings) {

    /**
     * Where a value came from. {@link #CODE} is only an engine-wide extension setting's: set on the
     * builder ({@link TaskEngineBuilder#set}).
     */
    public enum Source {
        /** The engine's built-in default. */
        DEFAULT,
        /** {@link GlobalOptions#defaults}, for every topic. */
        GLOBAL_DEFAULTS,
        /** {@link TaskRegistry#defaults}, for the module's topics. */
        MODULE_DEFAULTS,
        /** The topic's own options. */
        TOPIC,
        /** An override: {@link TaskEngineBuilder#overrides}, or {@code pgtasks.*} in Spring. */
        OVERRIDE,
        /** Set on the builder with {@link TaskEngineBuilder#set}. */
        CODE
    }

    /**
     * @param value  the value as text, as an override would give it
     * @param source the layer it came from
     */
    public record Setting(String value, Source source) {
    }

    public EffectiveSettings {
        settings = Map.copyOf(settings);
    }

    /**
     * One setting.
     *
     * @throws IllegalArgumentException for a key the topic has no setting for
     */
    public Setting get(String key) {
        Setting setting = settings.get(key);
        if (setting == null) {
            throw new IllegalArgumentException("No setting '" + key + "' for topic " + topic + "; known: " + settings.keySet());
        }
        return setting;
    }
}
