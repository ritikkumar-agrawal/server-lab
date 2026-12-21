package learn.tech_labs.raft.transport;


import learn.tech_labs.raft.NodeId;
import learn.tech_labs.raft.message.RaftMessage;

/**
 * Fire and forget. Raft assumes the network can drop, delay, duplicate and reorder,
 * so there is deliberately no return value and no delivery guarantee here.
 */
@FunctionalInterface
public interface Transport {

    void send(NodeId to, RaftMessage message);
}
