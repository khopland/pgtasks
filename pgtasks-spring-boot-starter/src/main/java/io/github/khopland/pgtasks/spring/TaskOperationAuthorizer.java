package io.github.khopland.pgtasks.spring;

import java.security.Principal;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.pgtasks.http.OperatorAuthorizer;
import io.github.khopland.pgtasks.http.OperatorCaller;
import io.github.khopland.pgtasks.http.TaskOperation;
import io.github.khopland.pgtasks.http.TaskOperationRequest;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.actuate.endpoint.SecurityContext;
import org.springframework.boot.actuate.endpoint.Show;

/**
 * Spring Boot Actuator adapter for operator authorization on {@link TaskEndpoint} (both at
 * {@code /actuator/tasks} and at the dashboard's own API).
 *
 * <p>Register a bean of this type to replace the default policy — for example to restrict mutations
 * per topic or delegate to an enterprise authorization service.
 *
 * @see TaskOperation
 * @see TaskOperationRequest
 * @see TaskEndpointProperties
 */
@FunctionalInterface
public interface TaskOperationAuthorizer {

    /**
     * Returns {@code true} if the caller in {@code security} is allowed to perform {@code request}.
     *
     * @param request  the operation, and (when applicable) its topic, action and extension view;
     *                 when {@code overview} computes {@code canMutate}, mutating operations are
     *                 probed with {@code null} topic and action
     * @param security the caller's security context ({@link SecurityContext#NONE} when none was supplied)
     */
    boolean isAllowed(TaskOperationRequest request, SecurityContext security);

    /**
     * Adapts this Spring {@link SecurityContext}-based authorizer to the transport-neutral
     * {@link OperatorAuthorizer} used by {@link io.github.khopland.pgtasks.http.OperatorApi}.
     */
    default OperatorAuthorizer toOperatorAuthorizer() {
        return (request, caller) -> isAllowed(request, toSecurityContext(caller));
    }

    private static SecurityContext toSecurityContext(OperatorCaller caller) {
        if (caller.equals(OperatorCaller.ANONYMOUS)) {
            return SecurityContext.NONE;
        }
        String actor = caller.actor();
        Principal principal = actor == null ? null : () -> actor;
        return new SecurityContext() {
            @Override
            public @Nullable Principal getPrincipal() {
                return principal;
            }

            @Override
            public boolean isUserInRole(String role) {
                return caller.isInRole(role);
            }
        };
    }

    /**
     * The default authorizer backed by {@link TaskEndpointProperties}:
     * <ul>
     *   <li>{@link TaskOperation#READ_VALUES}: uses {@code properties.showValues().isShown(security, properties.roles())}.</li>
     *   <li>Mutating operations ({@link TaskOperation#isMutating()}): allowed when {@code properties.writeRoles()} is empty;
     *       otherwise requires an authenticated principal with at least one role in {@code writeRoles}.</li>
     *   <li>Other read operations: allowed (endpoint access itself is controlled by Spring Security and Actuator).</li>
     * </ul>
     */
    static TaskOperationAuthorizer defaults(TaskEndpointProperties properties) {
        Objects.requireNonNull(properties, "properties");
        return defaults(properties.showValues(), properties.roles(), properties.writeRoles());
    }

    /**
     * The default authorizer for the given {@code showValues}, value-viewing {@code roles}, and
     * mutating {@code writeRoles}.
     */
    static TaskOperationAuthorizer defaults(Show showValues, Set<String> roles, Set<String> writeRoles) {
        Objects.requireNonNull(showValues, "showValues");
        Set<String> readValueRoles = Set.copyOf(Objects.requireNonNull(roles, "roles"));
        Set<String> allowedWriteRoles = Set.copyOf(Objects.requireNonNull(writeRoles, "writeRoles"));
        return (request, security) -> {
            if (request.operation() == TaskOperation.READ_VALUES) {
                return showValues.isShown(security, readValueRoles);
            }
            if (request.operation().isMutating()) {
                if (allowedWriteRoles.isEmpty()) {
                    return true;
                }
                if (security.getPrincipal() == null) {
                    return false;
                }
                for (String role : allowedWriteRoles) {
                    if (security.isUserInRole(role)) {
                        return true;
                    }
                }
                return false;
            }
            return true;
        };
    }
}
