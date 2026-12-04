package learn.lift_design.raft;


import learn.lift_design.raft.message.RaftMessage;
import learn.lift_design.raft.message.RaftMessage.*;
import learn.lift_design.raft.transport.Transport;

import java.util.*;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * One Raft node, step 2: leader election and heartbeats. No log replication yet.
 *
 * Threading model: every piece of mutable state below is touched by exactly one thread,
 * the node's own single thread executor. Messages and timers are just tasks on that thread.
 * No locks, no volatile on the state, and races simply cannot happen.
 * The only thing other threads may read is status().
 */
public final class RaftNode implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(RaftNode.class.getName());

    private final NodeId id;
    private final Set<NodeId> peers;
    private final RaftConfig config;
    private final Transport transport;
    private final ScheduledThreadPoolExecutor executor;
    private final Random random;

    // Raft state. Executor thread only.
    private Role role = Role.FOLLOWER;
    private long currentTerm = 0;
    private NodeId votedFor;       // null means no vote cast in currentTerm
    private NodeId leaderId;       // null means unknown
    private final Set<NodeId> votesGranted = new HashSet<>();
    private final Set<NodeId> preVotesGranted = new HashSet<>();
    private boolean preVoting;
    private static final long NEVER = Long.MIN_VALUE;
    private long lastLeaderContactNanos = NEVER;   // when a valid heartbeat last arrived
    private ScheduledFuture<?> electionTimer;
    private ScheduledFuture<?> heartbeatTimer;

    // Published copy for other threads.
    private volatile NodeStatus status;
    private volatile boolean running;
    private final Map<NodeId, Long> lastResponseNanos = new HashMap<>();

    public RaftNode(NodeId id, Set<NodeId> peers, RaftConfig config, Transport transport) {
        this.id = Objects.requireNonNull(id, "id");
        this.peers = Set.copyOf(peers);
        this.config = Objects.requireNonNull(config, "config");
        this.transport = Objects.requireNonNull(transport, "transport");
        if (this.peers.contains(id)) {
            throw new IllegalArgumentException("peers must not contain the node itself");
        }
        this.executor = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable, "raft-" + id);
            thread.setDaemon(true);
            return thread;
        });
        this.executor.setRemoveOnCancelPolicy(true);
        // Seed mixed with the id so nodes do not share timeouts, but a run stays reproducible.
        this.random = new Random(config.randomSeed() ^ id.value().hashCode());
        this.status = new NodeStatus(id, role, currentTerm, leaderId);
    }

    public NodeId id() {
        return id;
    }

    public NodeStatus status() {
        return status;
    }

    public void start() {
        if (running) {
            throw new IllegalStateException("already started");
        }
        running = true;
        submit(this::resetElectionTimer);
    }

    /** Entry point for the transport. Safe to call from any thread. */
    public void receive(RaftMessage message) {
        submit(() -> handle(message));
    }

    /** Simulates a crash. Pending timers and queued messages are discarded. */
    @Override
    public void close() {
        running = false;
        executor.shutdownNow();
    }

    // ---------------------------------------------------------------- dispatch

    private void handle(RaftMessage message) {
        // Sealed interface, so this switch is exhaustive without a default branch.
        switch (message) {
            case PreVote m -> onPreVote(m);
            case PreVoteResponse m -> onPreVoteResponse(m);
            case RequestVote m -> onRequestVote(m);
            case RequestVoteResponse m -> onRequestVoteResponse(m);
            case AppendEntries m -> onAppendEntries(m);
            case AppendEntriesResponse m -> onAppendEntriesResponse(m);
        }
    }

    // ---------------------------------------------------------------- election

    private void onElectionTimeout() {
        if (role == Role.LEADER) {
            return;
        }
        startPreVote();
    }

    /**
     * Round zero of an election. We ask first and touch nothing: no term bump, no vote, no role change.
     * An isolated node can fail this round forever and its term stays put, so when it comes back
     * it cannot knock over a healthy leader.
     */
    private void startPreVote() {
        preVoting = true;
        preVotesGranted.clear();
        preVotesGranted.add(id);
        resetElectionTimer();   // if this round fails we simply try again later

        if (preVotesGranted.size() >= quorum()) {   // single node cluster
            startElection();
            return;
        }
        PreVote request = new PreVote(id, currentTerm + 1, lastLogIndex(), lastLogTerm());
        peers.forEach(peer -> transport.send(peer, request));
    }

    private void onPreVote(PreVote request) {
        // Deliberately no state change here: no term update, no votedFor, no timer reset.
        boolean grant = request.term() > currentTerm
                && !leaderLooksAlive()
                && isLogUpToDate(request.lastLogTerm(), request.lastLogIndex());
        transport.send(request.from(), new PreVoteResponse(id, currentTerm, grant));
    }

    private void onPreVoteResponse(PreVoteResponse response) {
        if (response.term() > currentTerm) {
            becomeFollower(response.term(), null);   // we were simply behind
            return;
        }
        if (!preVoting || !response.granted()) {
            return;
        }
        preVotesGranted.add(response.from());
        if (preVotesGranted.size() >= quorum()) {
            startElection();   // the real one, this is where the term finally goes up
        }
    }

    /** The reason to refuse a pre-vote: we are the leader, or we heard one very recently. */
    private boolean leaderLooksAlive() {
        if (role == Role.LEADER) {
            return true;
        }
        return lastLeaderContactNanos != NEVER
                && System.nanoTime() - lastLeaderContactNanos < config.electionTimeoutMin().toNanos();
    }

    private void startElection() {
        preVoting = false;
        role = Role.CANDIDATE;
        currentTerm++;
        votedFor = id;                 // vote for ourselves
        leaderId = null;
        votesGranted.clear();
        votesGranted.add(id);
        publishStatus();
        LOG.log(System.Logger.Level.INFO, () -> id + " starts election for term " + currentTerm);

        // New random timeout. If this election splits the vote, the next one fires at a different time.
        resetElectionTimer();

        if (votesGranted.size() >= quorum()) {   // single node cluster
            becomeLeader();
            return;
        }
        RequestVote request = new RequestVote(id, currentTerm, lastLogIndex(), lastLogTerm());
        peers.forEach(peer -> transport.send(peer, request));
    }

    private void onRequestVote(RequestVote request) {
        if (leaderLooksAlive()) {
            transport.send(request.from(), new RequestVoteResponse(id, currentTerm, false));
            return;
        }
        if (request.term() > currentTerm) {
            becomeFollower(request.term(), null);
        }
        boolean grant = request.term() == currentTerm
                && (votedFor == null || votedFor.equals(request.from()))
                && isLogUpToDate(request.lastLogTerm(), request.lastLogIndex());

        if (grant) {
            votedFor = request.from();
            // Granting a vote counts as hearing from a viable leader candidate, so back off.
            resetElectionTimer();
        }
        // TODO step 4: currentTerm and votedFor must hit disk BEFORE this reply leaves the node.
        // Otherwise a restart can vote twice in one term and break election safety.
        transport.send(request.from(), new RequestVoteResponse(id, currentTerm, grant));
    }

    private void onRequestVoteResponse(RequestVoteResponse response) {
        if (response.term() > currentTerm) {
            becomeFollower(response.term(), null);
            return;
        }
        // Stale replies (older term, or we are no longer a candidate) are ignored.
        if (role != Role.CANDIDATE || response.term() != currentTerm || !response.voteGranted()) {
            return;
        }
        votesGranted.add(response.from());
        if (votesGranted.size() >= quorum()) {
            becomeLeader();
        }
    }

    // ---------------------------------------------------------------- heartbeats

    private void onAppendEntries(AppendEntries request) {
        if (request.term() < currentTerm) {
            // Old leader that has not noticed it was replaced. Reply with our term so it steps down.
            transport.send(request.from(), new AppendEntriesResponse(id, currentTerm, false));
            return;
        }
        lastLeaderContactNanos = System.nanoTime();
        if (role == Role.LEADER && request.term() == currentTerm) {
            // Two leaders in one term. Election safety is broken, so shout.
            LOG.log(System.Logger.Level.ERROR, () -> id + " saw a second leader in term " + currentTerm);
        }
        if (request.term() > currentTerm || role != Role.FOLLOWER) {
            // Higher term, or a candidate that lost to a leader of its own term.
            becomeFollower(request.term(), request.from());
        } else if (!request.from().equals(leaderId)) {
            leaderId = request.from();
            publishStatus();
        }
        resetElectionTimer();
        // TODO step 3: consistency check on prevLogIndex and prevLogTerm goes here.
        transport.send(request.from(), new AppendEntriesResponse(id, currentTerm, true));
    }

    private void onAppendEntriesResponse(AppendEntriesResponse response) {
        if (response.term() > currentTerm) {
            becomeFollower(response.term(), null);
            return;
        }
        if (role == Role.LEADER && response.term() == currentTerm) {
            lastResponseNanos.put(response.from(), System.nanoTime());
        }
    }

    private void leaderTick() {
        if (!hasQuorumContact()) {
            // Same term, so our own vote in this term is kept
            becomeFollower(currentTerm, null);
            return;
        }
        sendHeartbeats();
    }

    private boolean hasQuorumContact() {
        long now = System.nanoTime();
        // Window is the max election timeout, about 7 heartbeats, so a few lost messages do not cause flapping
        long window = config.electionTimeoutMax().toNanos();
        long reachable = 1 + peers.stream()   // the 1 is ourselves
                .filter(peer -> {
                    Long last = lastResponseNanos.get(peer);
                    return last != null && now - last < window;
                })
                .count();
        return reachable >= quorum();
    }

    private void sendHeartbeats() {
        AppendEntries heartbeat = new AppendEntries(id, currentTerm);
        peers.forEach(peer -> transport.send(peer, heartbeat));
    }

    // ---------------------------------------------------------------- role changes

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = id;
        cancel(electionTimer);
        electionTimer = null;
        publishStatus();
        LOG.log(System.Logger.Level.INFO, () -> id + " is leader for term " + currentTerm);
        long now = System.nanoTime();
        peers.forEach(peer -> lastResponseNanos.put(peer, now));
        sendHeartbeats();   // immediately, so followers do not time out while we wait for the first tick
        long interval = config.heartbeatInterval().toMillis();
        heartbeatTimer = executor.scheduleWithFixedDelay(
                guarded(this::leaderTick), interval, interval, TimeUnit.MILLISECONDS);
    }

    private void becomeFollower(long newTerm, NodeId newLeader) {
        boolean wasLeader = role == Role.LEADER;
        if (newTerm > currentTerm) {
            currentTerm = newTerm;
            votedFor = null;           // a new term means a fresh vote
        }
        role = Role.FOLLOWER;
        leaderId = newLeader;
        votesGranted.clear();
        preVoting = false;
        cancel(heartbeatTimer);
        heartbeatTimer = null;
        if (wasLeader) {
            resetElectionTimer();      // leaders had no election timer, followers must have one
        }
        publishStatus();
        LOG.log(System.Logger.Level.INFO, () -> id + " is follower in term " + currentTerm);
    }

    // ---------------------------------------------------------------- helpers

    private int quorum() {
        return (peers.size() + 1) / 2 + 1;
    }

    /** Raft section 5.4.1: only vote for a candidate whose log is at least as complete as ours. */
    private boolean isLogUpToDate(long candidateLastTerm, long candidateLastIndex) {
        return candidateLastTerm > lastLogTerm()
                || (candidateLastTerm == lastLogTerm() && candidateLastIndex >= lastLogIndex());
    }

    // Placeholders until the log exists in step 3. An empty log is index 0, term 0.
    private long lastLogIndex() {
        return 0;
    }

    private long lastLogTerm() {
        return 0;
    }

    private void resetElectionTimer() {
        cancel(electionTimer);
        long min = config.electionTimeoutMin().toMillis();
        long max = config.electionTimeoutMax().toMillis();
        long timeout = min + random.nextLong(max - min + 1);
        electionTimer = executor.schedule(guarded(this::onElectionTimeout), timeout, TimeUnit.MILLISECONDS);
    }

    private static void cancel(ScheduledFuture<?> timer) {
        if (timer != null) {
            timer.cancel(false);
        }
    }

    private void publishStatus() {
        status = new NodeStatus(id, role, currentTerm, leaderId);
    }

    private void submit(Runnable task) {
        if (!running) {
            return;
        }
        try {
            executor.execute(guarded(task));
        } catch (RejectedExecutionException ignored) {
            // Node was closed between the check and the submit. Nothing to do.
        }
    }

    /**
     * Scheduled tasks swallow exceptions silently inside their Future.
     * Without this wrapper a bug in a timer would just make the node go quiet.
     */
    private Runnable guarded(Runnable task) {
        return () -> {
            if (!running) {
                return;
            }
            try {
                task.run();
            } catch (RuntimeException e) {
                LOG.log(System.Logger.Level.ERROR, id + " task failed", e);
            }
        };
    }
}
