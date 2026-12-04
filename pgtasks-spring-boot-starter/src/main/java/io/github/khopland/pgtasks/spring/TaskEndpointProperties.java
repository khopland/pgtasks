package io.github.khopland.pgtasks.spring;

import java.util.Set;

import org.springframework.boot.actuate.endpoint.Show;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * {@code management.endpoint.tasks.*}: who sees the tasks endpoint's payloads, outputs and error
 * messages, and which roles may perform mutating operator actions.
 *
 * @param showValues never (the default), when-authorized or always
 * @param roles      with when-authorized, the roles that see values; any authenticated user if empty
 * @param writeRoles the roles that may run mutating actions (revive, discard, release, run-now,
 *                   cancel, pause, resume, purge, delete and extension actions); any caller the
 *                   endpoint's security lets through if empty
 */
@ConfigurationProperties("management.endpoint.tasks")
public record TaskEndpointProperties(@DefaultValue("never") Show showValues, Set<String> roles, Set<String> writeRoles) {

    @ConstructorBinding
    public TaskEndpointProperties {
        roles = roles == null ? Set.of() : Set.copyOf(roles);
        writeRoles = writeRoles == null ? Set.of() : Set.copyOf(writeRoles);
    }

    /** Preserves compatibility with callers that only specify value visibility. */
    public TaskEndpointProperties(Show showValues, Set<String> roles) {
        this(showValues, roles, Set.of());
    }
}
