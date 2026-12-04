package io.github.khopland.pgtasks.admin;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * A node registered in the store, as of its last heartbeat. Every start registers a new node, and
 * housekeeping forgets nodes that have been gone for long.
 */
public final class NodeView {

    private final int id;
    private final String name;
    private final @Nullable String version;
    private final Instant startedAt;
    private final Instant heartbeatAt;
    private final List<String> leases;

    private NodeView(int id, String name, @Nullable String version, Instant startedAt, Instant heartbeatAt, List<String> leases) {
        this.id = id;
        this.name = Objects.requireNonNull(name, "name");
        this.version = version;
        this.startedAt = Objects.requireNonNull(startedAt, "startedAt");
        this.heartbeatAt = Objects.requireNonNull(heartbeatAt, "heartbeatAt");
        this.leases = List.copyOf(leases);
    }

    /** A registered node with its id, name, start time, and last heartbeat. */
    public static NodeView of(int id, String name, Instant startedAt, Instant heartbeatAt) {
        return new NodeView(id, name, null, startedAt, heartbeatAt, List.of());
    }

    /** The node's store id. */
    public int id() {
        return id;
    }

    /** The node's name. */
    public String name() {
        return name;
    }

    /** The application version reported by the node, or null. */
    public @Nullable String version() {
        return version;
    }

    /** When the node registered. */
    public Instant startedAt() {
        return startedAt;
    }

    /** When the node last sent a heartbeat. */
    public Instant heartbeatAt() {
        return heartbeatAt;
    }

    /** The cluster-wide jobs it currently leads, such as {@code housekeeping}. */
    public List<String> leases() {
        return leases;
    }

    /** Returns a copy with the application version. */
    public NodeView withVersion(@Nullable String version) {
        return new NodeView(id, name, version, startedAt, heartbeatAt, leases);
    }

    /** Returns a copy with the leases currently held by this node. */
    public NodeView withLeases(List<String> leases) {
        return new NodeView(id, name, version, startedAt, heartbeatAt, leases);
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof NodeView that
            && id == that.id
            && name.equals(that.name)
            && Objects.equals(version, that.version)
            && startedAt.equals(that.startedAt)
            && heartbeatAt.equals(that.heartbeatAt)
            && leases.equals(that.leases);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, name, version, startedAt, heartbeatAt, leases);
    }

    @Override
    public String toString() {
        return "NodeView[id=" + id + ", name=" + name + ", version=" + version + ", startedAt=" + startedAt
            + ", heartbeatAt=" + heartbeatAt + ", leases=" + leases + "]";
    }
}
