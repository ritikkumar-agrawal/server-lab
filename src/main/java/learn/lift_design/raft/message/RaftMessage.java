package learn.lift_design.raft.message;


import learn.lift_design.raft.NodeId;

/**
 * Everything that travels between nodes. Sealed, so a switch over it is checked
 * by the compiler: add a new message type and every handler that forgets it fails to compile.
 */
public sealed interface RaftMessage {

    NodeId from();

    long term();

    /** Candidate asks for a vote. The candidate id is "from". */
    record RequestVote(NodeId from, long term, long lastLogIndex, long lastLogTerm) implements RaftMessage {}

    /**
     * Pre-vote: "would you vote for me if I started an election?"
     * term is the term the sender WOULD use. Receivers change no state at all.
     */
    record PreVote(NodeId from, long term, long lastLogIndex, long lastLogTerm) implements RaftMessage {}

    /** term is the responder's own current term, so a stale sender can catch up. */
    record PreVoteResponse(NodeId from, long term, boolean granted) implements RaftMessage {}

    record RequestVoteResponse(NodeId from, long term, boolean voteGranted) implements RaftMessage {}

    /**
     * Heartbeat only for now. Step 3 adds prevLogIndex, prevLogTerm, entries and leaderCommit.
     */
    record AppendEntries(NodeId from, long term) implements RaftMessage {}

    record AppendEntriesResponse(NodeId from, long term, boolean success) implements RaftMessage {}
}