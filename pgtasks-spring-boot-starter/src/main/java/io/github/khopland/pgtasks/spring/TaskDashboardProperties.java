package io.github.khopland.pgtasks.spring;

import java.util.Objects;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * {@code pgtasks.dashboard.*}: a web page over the {@code tasks} Actuator endpoint, for Spring MVC
 * applications. It has no data of its own: everything it shows and changes goes through the
 * endpoint, with the endpoint's security and its {@code show-values}.
 */
@ConfigurationProperties("pgtasks.dashboard")
public final class TaskDashboardProperties {

    /** Where the page's data comes from. */
    public enum Api {
        /** The tasks Actuator endpoint, with Actuator's exposure and security. */
        ACTUATOR,
        /** The same operations at {@code <path>/api}, next to the page, on the application's port. */
        DASHBOARD
    }

    /** Off by default. */
    private final boolean enabled;

    /** Where the page is served, /pgtasks by default. */
    private final String path;

    /**
     * The tasks endpoint as the browser reaches it, when it isn't the context path, actuator base
     * path and /tasks on the same server, such as behind a proxy that rewrites paths.
     */
    private final @Nullable String endpoint;

    /**
     * Where the page's data comes from: actuator (the default), the tasks endpoint; or dashboard,
     * the same operations served under the page's own path, ending in /api, on the application's
     * port, for when Actuator runs on a port the browser can't reach, as in Kubernetes. Then the
     * application's own security must protect every path under the dashboard path.
     */
    private final Api api;

    @ConstructorBinding
    TaskDashboardProperties(@DefaultValue("false") boolean enabled, @DefaultValue("/pgtasks") String path,
                            @Nullable String endpoint, @DefaultValue("actuator") @Nullable Api api) {
        String trimmed = path.strip();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        if (trimmed.isEmpty() || !trimmed.startsWith("/") || trimmed.contains("*") || trimmed.contains("{")) {
            throw new IllegalArgumentException("pgtasks.dashboard.path is a path of its own, such as /pgtasks, not '" + path + "'");
        }
        String cleanEndpoint = endpoint == null || endpoint.isBlank() ? null : endpoint.strip();
        Api effectiveApi = api == null ? Api.ACTUATOR : api;
        if (cleanEndpoint != null && effectiveApi == Api.DASHBOARD) {
            throw new IllegalArgumentException("pgtasks.dashboard.endpoint points the page at an Actuator endpoint, "
                + "and pgtasks.dashboard.api=dashboard serves the API next to the page: set one of them");
        }
        this.enabled = enabled;
        this.path = trimmed;
        this.endpoint = cleanEndpoint;
        this.api = effectiveApi;
    }

    /** Whether the dashboard is enabled. */
    public boolean enabled() {
        return enabled;
    }

    /** Where the dashboard page is served. */
    public String path() {
        return path;
    }

    /** The browser-reachable tasks endpoint URL, or null for the default. */
    public @Nullable String endpoint() {
        return endpoint;
    }

    /** Where the dashboard reads and mutates data. */
    public Api api() {
        return api;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof TaskDashboardProperties that
            && enabled == that.enabled
            && path.equals(that.path)
            && Objects.equals(endpoint, that.endpoint)
            && api == that.api;
    }

    @Override
    public int hashCode() {
        return Objects.hash(enabled, path, endpoint, api);
    }

    @Override
    public String toString() {
        return "TaskDashboardProperties[enabled=" + enabled + ", path=" + path + ", endpoint=" + endpoint + ", api=" + api + "]";
    }
}
