package learn.lift_design.raft;

import java.time.Duration;
import java.util.Objects;

/**
 * Timing knobs. Raft only stays stable when
 * broadcast time (heartbeat) is much smaller than election timeout,
 * which is much smaller than the time between failures.
 */
public record RaftConfig(
        Duration electionTimeoutMin,
        Duration electionTimeoutMax,
        Duration heartbeatInterval,
        long randomSeed) {

    public RaftConfig {
        Objects.requireNonNull(electionTimeoutMin, "electionTimeoutMin");
        Objects.requireNonNull(electionTimeoutMax, "electionTimeoutMax");
        Objects.requireNonNull(heartbeatInterval, "heartbeatInterval");
        if (electionTimeoutMin.isZero() || electionTimeoutMin.isNegative()) {
            throw new IllegalArgumentException("electionTimeoutMin must be positive");
        }
        if (electionTimeoutMax.compareTo(electionTimeoutMin) < 0) {
            throw new IllegalArgumentException("electionTimeoutMax must be >= electionTimeoutMin");
        }
        if (heartbeatInterval.compareTo(electionTimeoutMin) >= 0) {
            throw new IllegalArgumentException("heartbeatInterval must be shorter than the election timeout");
        }
    }

    public static RaftConfig defaults() {
        return new RaftConfig(Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(40), 42L);
    }

    public RaftConfig withSeed(long seed) {
        return new RaftConfig(electionTimeoutMin, electionTimeoutMax, heartbeatInterval, seed);
    }
}
