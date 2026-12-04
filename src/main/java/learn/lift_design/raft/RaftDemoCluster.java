package learn.lift_design.raft;



import jakarta.annotation.PostConstruct;   // Boot 2.x: javax.annotation
import jakarta.annotation.PreDestroy;
import learn.lift_design.raft.transport.FakeNetwork;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class RaftDemoCluster {

    private static final Logger log = LoggerFactory.getLogger(RaftDemoCluster.class);

    private final FakeNetwork network = new FakeNetwork(7L);
    private final Map<NodeId, RaftNode> nodes = new LinkedHashMap<>();
    private final Set<NodeId> crashed = ConcurrentHashMap.newKeySet();
    private volatile boolean running = true;

    // Runs once when Spring starts the app: builds 3 nodes and starts them
    @PostConstruct
    void start() {
        RaftConfig config = RaftConfig.defaults().withSeed(7L);
        List<NodeId> ids = List.of(new NodeId("n1"), new NodeId("n2"), new NodeId("n3"));

        for (NodeId id : ids) {
            Set<NodeId> peers = new HashSet<>(ids);
            peers.remove(id);
            RaftNode node = new RaftNode(id, peers, config, network);
            network.register(id, node::receive);   // network delivers messages into the node
            nodes.put(id, node);
        }
        nodes.values().forEach(RaftNode::start);
        startWatcher();
    }

    // Logs a line only when a node changes role, term or leader, so you can read the election like a story
    private void startWatcher() {
        Thread watcher = new Thread(() -> {
            Map<NodeId, NodeStatus> last = new HashMap<>();
            while (running) {
                for (RaftNode node : nodes.values()) {
                    NodeStatus s = node.status();
                    if (!s.equals(last.get(s.id()))) {
                        last.put(s.id(), s);
                        log.info("{} is {} term={} leader={}",
                                s.id(), s.role(), s.term(), s.leader().map(NodeId::toString).orElse("unknown"));
                    }
                }
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }, "raft-watcher");
        watcher.setDaemon(true);
        watcher.start();
    }

    public List<NodeStatus> statuses() {
        return nodes.values().stream().map(RaftNode::status).toList();
    }

    public void isolate(String id) {
        network.isolate(find(id).id());
        log.warn(">>> {} isolated from the network", id);
    }

    public void heal() {
        network.heal();
        log.warn(">>> network healed");
    }

    // A crashed node stays dead until you restart the app (no recovery before step 4)
    public void crash(String id) {
        RaftNode node = find(id);
        node.close();
        network.unregister(node.id());
        crashed.add(node.id());
        log.warn(">>> {} crashed", id);
    }

    private RaftNode find(String id) {
        RaftNode node = nodes.get(new NodeId(id));
        if (node == null) {
            throw new IllegalArgumentException("Unknown node: " + id);
        }
        return node;
    }
    public boolean isAlive(NodeId id) {
        return !crashed.contains(id);
    }

    // Runs when Spring shuts down, so no node threads are left behind
    @PreDestroy
    void stop() {
        running = false;
        nodes.values().forEach(RaftNode::close);
        network.close();
    }
}