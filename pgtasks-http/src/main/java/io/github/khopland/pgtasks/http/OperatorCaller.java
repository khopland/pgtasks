package io.github.khopland.pgtasks.http;

import java.util.Objects;
import java.util.Set;

import org.jspecify.annotations.Nullable;

/**
 * Transport-neutral identity and roles of a caller invoking {@link OperatorApi}.
 */
public interface OperatorCaller {

    /** An unauthenticated caller with no roles. */
    OperatorCaller ANONYMOUS = new OperatorCaller() {
        @Override
        public @Nullable String actor() {
            return null;
        }

        @Override
        public boolean isInRole(String role) {
            return false;
        }

        @Override
        public String toString() {
            return "OperatorCaller[anonymous]";
        }
    };

    /** The authenticated principal name, or {@code null} when unauthenticated. */
    @Nullable String actor();

    /** Whether the caller holds the given role. */
    boolean isInRole(String role);

    /** Creates an {@link OperatorCaller} with the given principal name and roles. */
    static OperatorCaller of(@Nullable String actor, Set<String> roles) {
        Set<String> allowed = Set.copyOf(Objects.requireNonNull(roles, "roles"));
        if (actor == null && allowed.isEmpty()) {
            return ANONYMOUS;
        }
        return new OperatorCaller() {
            @Override
            public @Nullable String actor() {
                return actor;
            }

            @Override
            public boolean isInRole(String role) {
                return allowed.contains(role);
            }

            @Override
            public String toString() {
                return "OperatorCaller[actor=" + actor + ", roles=" + allowed + "]";
            }
        };
    }

    /** Creates an {@link OperatorCaller} with the given principal name and roles. */
    static OperatorCaller of(@Nullable String actor, String... roles) {
        return of(actor, Set.of(roles));
    }
}
