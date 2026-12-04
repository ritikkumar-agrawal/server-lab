package learn.lift_design.raft;

import java.util.Objects;
import java.util.Optional;

/**
 * Immutable view of a node, safe to read from any thread.
 * leaderId is null while the node does not know who the leader is, use leader() instead.
 */
public record NodeStatus(NodeId id, Role role, long term, NodeId leaderId) {

    public NodeStatus {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(role, "role");
    }

    public Optional<NodeId> leader() {
        return Optional.ofNullable(leaderId);
    }
}
