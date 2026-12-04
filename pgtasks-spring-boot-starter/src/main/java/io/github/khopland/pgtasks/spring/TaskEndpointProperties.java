package io.github.khopland.pgtasks.spring;

import java.util.Objects;
import java.util.Set;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.actuate.endpoint.Show;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * {@code management.endpoint.tasks.*}: who sees the tasks endpoint's payloads, outputs and error
 * messages, and which roles may perform mutating operator actions.
 */
@ConfigurationProperties("management.endpoint.tasks")
public final class TaskEndpointProperties {

    /** Never (the default), when-authorized or always. */
    private final Show showValues;

    /** With when-authorized, the roles that see values; any authenticated user if empty. */
    private final Set<String> roles;

    /**
     * The roles that may run mutating actions (revive, discard, release, run-now, cancel, pause,
     * resume, purge, delete and extension actions); any caller the endpoint's security lets
     * through if empty.
     */
    private final Set<String> writeRoles;

    @ConstructorBinding
    TaskEndpointProperties(@DefaultValue("never") Show showValues, @Nullable Set<String> roles, @Nullable Set<String> writeRoles) {
        this.showValues = Objects.requireNonNull(showValues, "showValues");
        this.roles = roles == null ? Set.of() : Set.copyOf(roles);
        this.writeRoles = writeRoles == null ? Set.of() : Set.copyOf(writeRoles);
    }

    /** Default settings: values never shown, no role restrictions. */
    public static TaskEndpointProperties defaults() {
        return new TaskEndpointProperties(Show.NEVER, Set.of(), Set.of());
    }

    /** Whether payloads, outputs and error messages are shown. */
    public Show showValues() {
        return showValues;
    }

    /** Roles allowed to see values when {@link #showValues()} is {@link Show#WHEN_AUTHORIZED}. */
    public Set<String> roles() {
        return roles;
    }

    /** Roles allowed to perform mutating operator actions. */
    public Set<String> writeRoles() {
        return writeRoles;
    }

    /** Returns a copy with the given value visibility. */
    public TaskEndpointProperties withShowValues(Show showValues) {
        return new TaskEndpointProperties(showValues, roles, writeRoles);
    }

    /** Returns a copy with the given roles for value visibility. */
    public TaskEndpointProperties withRoles(Set<String> roles) {
        return new TaskEndpointProperties(showValues, roles, writeRoles);
    }

    /** Returns a copy with the given roles for mutating actions. */
    public TaskEndpointProperties withWriteRoles(Set<String> writeRoles) {
        return new TaskEndpointProperties(showValues, roles, writeRoles);
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof TaskEndpointProperties that
            && showValues == that.showValues
            && roles.equals(that.roles)
            && writeRoles.equals(that.writeRoles);
    }

    @Override
    public int hashCode() {
        return Objects.hash(showValues, roles, writeRoles);
    }

    @Override
    public String toString() {
        return "TaskEndpointProperties[showValues=" + showValues + ", roles=" + roles + ", writeRoles=" + writeRoles + "]";
    }
}
