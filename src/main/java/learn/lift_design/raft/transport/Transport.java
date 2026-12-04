package learn.lift_design.raft.transport;


import learn.lift_design.raft.NodeId;
import learn.lift_design.raft.message.RaftMessage;

/**
 * Fire and forget. Raft assumes the network can drop, delay, duplicate and reorder,
 * so there is deliberately no return value and no delivery guarantee here.
 */
@FunctionalInterface
public interface Transport {

    void send(NodeId to, RaftMessage message);
}
