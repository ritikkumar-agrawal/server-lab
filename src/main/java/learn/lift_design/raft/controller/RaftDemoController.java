package learn.lift_design.raft.controller;

import learn.lift_design.raft.RaftDemoCluster;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/raft")
public class RaftDemoController {

    // Flat JSON, because NodeId as a record would serialize as {"value":"n1"}
    record NodeView(String id, String role, long term, String leader, boolean alive) {}


    private final RaftDemoCluster cluster;

    public RaftDemoController(RaftDemoCluster cluster) {
        this.cluster = cluster;
    }

    @GetMapping("/status")
    public List<NodeView> status() {
        return cluster.statuses().stream()
                .map(s -> new NodeView(s.id().toString(), s.role().name(), s.term(),
                        s.leader().map(Object::toString).orElse(null),
                        cluster.isAlive(s.id())))
                .toList();
    }

    @PostMapping("/nodes/{id}/isolate")
    public ResponseEntity<Void> isolate(@PathVariable String id) {
        cluster.isolate(id);
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/nodes/{id}/crash")
    public ResponseEntity<Void> crash(@PathVariable String id) {
        cluster.crash(id);
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/network/heal")
    public ResponseEntity<Void> heal() {
        cluster.heal();
        return ResponseEntity.accepted().build();
    }

    @ExceptionHandler(IllegalArgumentException.class)
    @ResponseStatus(HttpStatus.NOT_FOUND)
    String notFound(IllegalArgumentException e) {
        return e.getMessage();
    }
}