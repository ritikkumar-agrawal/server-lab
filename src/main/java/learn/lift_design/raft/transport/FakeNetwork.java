package learn.lift_design.raft.transport;



import learn.lift_design.raft.NodeId;
import learn.lift_design.raft.message.RaftMessage;

import java.time.Duration;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * In-memory network where you control the chaos: random delay, message loss and isolation.
 * The delivery pool has several threads on purpose, so messages with different delays
 * overtake each other and you get reordering without extra code.
 */
public final class FakeNetwork implements Transport, AutoCloseable {

    private final Map<NodeId, Consumer<RaftMessage>> endpoints = new ConcurrentHashMap<>();
    private final Set<NodeId> isolated = ConcurrentHashMap.newKeySet();
    private final ScheduledThreadPoolExecutor scheduler;
    private final Random random;

    private volatile double dropRate = 0.0;
    private volatile long minDelayMs = 1;
    private volatile long maxDelayMs = 10;

    public FakeNetwork(long seed) {
        this.random = new Random(seed);
        this.scheduler = new ScheduledThreadPoolExecutor(4, runnable -> {
            Thread thread = new Thread(runnable, "fake-network");
            thread.setDaemon(true);
            return thread;
        });
    }

    public void register(NodeId id, Consumer<RaftMessage> handler) {
        endpoints.put(id, handler);
    }

    /** Simulates a crashed node: nothing is delivered to it any more. */
    public void unregister(NodeId id) {
        endpoints.remove(id);
    }

    /** Cuts the node off in both directions. Messages already in flight are dropped too. */
    public void isolate(NodeId id) {
        isolated.add(id);
    }

    public void heal() {
        isolated.clear();
    }

    public void setDropRate(double dropRate) {
        if (dropRate < 0.0 || dropRate > 1.0) {
            throw new IllegalArgumentException("dropRate must be between 0 and 1");
        }
        this.dropRate = dropRate;
    }

    public void setDelay(Duration min, Duration max) {
        if (max.compareTo(min) < 0) {
            throw new IllegalArgumentException("max delay must be >= min delay");
        }
        this.minDelayMs = min.toMillis();
        this.maxDelayMs = max.toMillis();
    }

    @Override
    public void send(NodeId to, RaftMessage message) {
        if (isBlocked(message.from(), to) || random.nextDouble() < dropRate) {
            return;
        }
        long delay = minDelayMs + random.nextLong(maxDelayMs - minDelayMs + 1);
        scheduler.schedule(() -> deliver(to, message), delay, TimeUnit.MILLISECONDS);
    }

    private void deliver(NodeId to, RaftMessage message) {
        // Checked again at delivery time, so a partition that starts mid-flight still bites.
        if (isBlocked(message.from(), to)) {
            return;
        }
        Consumer<RaftMessage> handler = endpoints.get(to);
        if (handler != null) {
            handler.accept(message);
        }
    }

    private boolean isBlocked(NodeId from, NodeId to) {
        return isolated.contains(from) || isolated.contains(to);
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
