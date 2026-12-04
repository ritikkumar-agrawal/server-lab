package learn.lift_design.raft;

import learn.lift_design.raft.transport.FakeNetwork;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RaftElectionDemoTest {

    @Test
    void threeNodeClusterElectsExactlyOneLeader() throws InterruptedException {
        RaftConfig config = RaftConfig.defaults();

        try (FakeNetwork network = new FakeNetwork(1234L);
             RaftNode nodeA = new RaftNode(new NodeId("A"), Set.of(new NodeId("B"), new NodeId("C")), config, network);
             RaftNode nodeB = new RaftNode(new NodeId("B"), Set.of(new NodeId("A"), new NodeId("C")), config, network);
             RaftNode nodeC = new RaftNode(new NodeId("C"), Set.of(new NodeId("A"), new NodeId("B")), config, network)) {
            List<RaftNode> nodes = List.of(nodeA, nodeB, nodeC);

            for (RaftNode node : nodes) {
                network.register(node.id(), node::receive);
            }
            for (RaftNode node : nodes) {
                node.start();
            }

            boolean elected = false;
            long deadline = System.nanoTime() + 2_000_000_000L;
            while (System.nanoTime() < deadline) {
                List<NodeStatus> statuses = nodes.stream().map(RaftNode::status).toList();
                List<NodeStatus> leaders = statuses.stream()
                        .filter(status -> status.role() == Role.LEADER)
                        .toList();
                if (leaders.size() == 1) {
                    elected = true;
                    break;
                }
                Thread.sleep(20);
            }

            assertTrue(elected);
            assertEquals(1, nodes.stream()
                    .map(RaftNode::status)
                    .filter(status -> status.role() == Role.LEADER)
                    .count());
        }
    }
}
