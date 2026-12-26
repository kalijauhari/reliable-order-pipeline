package com.example.orderpipeline.events.dlt;

import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Local-only operator tooling. There is no authentication: do not expose it beyond localhost, and turn it
 * off with {@code pipeline.dlt-admin.enabled=false} anywhere it could be reached.
 */
@RestController
@RequestMapping("/admin/dlt")
public class DeadLetterAdminController {

    private static final int MAX_LIMIT = 1000;

    private final DeadLetterAdmin admin;

    public DeadLetterAdminController(DeadLetterAdmin admin) {
        this.admin = admin;
    }

    @GetMapping
    public List<DeadLetter> list(@RequestParam(defaultValue = "100") int limit) {
        return admin.list(Math.max(1, Math.min(limit, MAX_LIMIT)));
    }

    /** Republishes one dead letter, identified by the topic, partition and offset shown by {@link #list}. */
    @PostMapping("/replay")
    public ResponseEntity<DeadLetter> replay(@RequestParam String topic, @RequestParam int partition,
                                             @RequestParam long offset) {
        return admin.replay(topic, partition, offset)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }
}
