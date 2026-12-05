package io.github.khopland.pgtasks.http;

import java.util.Objects;
import java.util.Set;

/**
 * Decides whether a caller may perform an operator request on {@link OperatorApi}.
 *
 * @see TaskOperation
 * @see TaskOperationRequest
 * @see OperatorCaller
 */
@FunctionalInterface
public interface OperatorAuthorizer {

    /**
     * Returns {@code true} if {@code caller} is allowed to perform {@code request}.
     *
     * @param request the operation and (when applicable) its topic, action and extension view; when
     *                {@code overview} computes {@code canMutate}, mutating operations are probed
     *                with {@code null} topic and action
     * @param caller  the caller's identity and roles ({@link OperatorCaller#ANONYMOUS} when none)
     */
    boolean isAllowed(TaskOperationRequest request, OperatorCaller caller);

    /**
     * Simple policy controlling value visibility and read-only mode regardless of caller identity.
     */
    static OperatorAuthorizer defaults(boolean showValues, boolean readOnly) {
        return (request, caller) -> {
            if (request.operation() == TaskOperation.READ_VALUES) {
                return showValues;
            }
            if (request.operation().isMutating()) {
                return !readOnly;
            }
            return true;
        };
    }

    /**
     * Role-based policy:
     * <ul>
     *   <li>{@link TaskOperation#READ_VALUES}: allowed if {@code alwaysShowValues} is true, or the
     *       caller is authenticated and has at least one role in {@code readValueRoles} (when non-empty).</li>
     *   <li>Mutating operations: allowed when {@code writeRoles} is empty; otherwise requires an
     *       authenticated caller with at least one role in {@code writeRoles}.</li>
     *   <li>Other read operations: allowed.</li>
     * </ul>
     */
    static OperatorAuthorizer roles(boolean alwaysShowValues, Set<String> readValueRoles, Set<String> writeRoles) {
        Set<String> valueRoles = Set.copyOf(Objects.requireNonNull(readValueRoles, "readValueRoles"));
        Set<String> allowedWriteRoles = Set.copyOf(Objects.requireNonNull(writeRoles, "writeRoles"));
        return (request, caller) -> {
            if (request.operation() == TaskOperation.READ_VALUES) {
                if (alwaysShowValues) {
                    return true;
                }
                return !valueRoles.isEmpty() && hasAnyRole(caller, valueRoles);
            }
            if (request.operation().isMutating()) {
                if (allowedWriteRoles.isEmpty()) {
                    return true;
                }
                return hasAnyRole(caller, allowedWriteRoles);
            }
            return true;
        };
    }

    private static boolean hasAnyRole(OperatorCaller caller, Set<String> roles) {
        if (caller.actor() == null) {
            return false;
        }
        for (String role : roles) {
            if (caller.isInRole(role)) {
                return true;
            }
        }
        return false;
    }
}
