package learn.lift_design.raft;

import org.jspecify.annotations.NonNull;

import java.util.Objects;

/** Identity of a node in the cluster. A record gives us equals/hashCode for free. */
public record NodeId(@NonNull String value) {

    public NodeId {
        Objects.requireNonNull(value, "value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("NodeId must not be blank");
        }
    }

    @Override
    public @NonNull String toString() {
        return value;
    }
}
