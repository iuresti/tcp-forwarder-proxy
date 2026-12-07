package com.iuresti.proxy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

@RestController
public class ConfigController {

    private static final Logger logger = LoggerFactory.getLogger(ConfigController.class);
    private final Map<Integer, TcpForwarder> activeRules = new HashMap<>();

    @PostMapping("forward")
    public ResponseEntity<Void> startListening(@RequestBody ForwardRule forwardRule) {

        if (!activeRules.containsKey(forwardRule.getListenPort())) {
            TcpForwarder tcpForwarder = new TcpForwarder(forwardRule);
            try {
                tcpForwarder.start();
            } catch (IOException e) {
                logger.error("Unable to listen on port {}", forwardRule.getListenPort(), e);
                return ResponseEntity.badRequest().build();
            }
            activeRules.put(forwardRule.getListenPort(), tcpForwarder);
        } else {
            return ResponseEntity.badRequest().build();
        }

        return ResponseEntity.ok().build();
    }

    @GetMapping("forward")
    public ResponseEntity<Map<Integer, TcpForwarder>> activeListeners() {

        return ResponseEntity.ok(activeRules);
    }

    @DeleteMapping("forward/{port}")
    public ResponseEntity<Void> stopListening(@PathVariable int port) {

        if (activeRules.containsKey(port)) {
            activeRules.get(port).stop();
            activeRules.remove(port);
        } else {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.noContent().build();
    }

    @PostMapping("forward/block-responses/{port}")
    public ResponseEntity<Void> blockResponses(@PathVariable int port) {
        if (activeRules.containsKey(port)) {
            activeRules.get(port).blockInput();
        } else {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.ok().build();
    }

    @PostMapping("forward/unblock-responses/{port}")
    public ResponseEntity<Void> unblockResponses(@PathVariable int port) {
        if (activeRules.containsKey(port)) {
            activeRules.get(port).unblockInput();
        } else {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.ok().build();
    }

    @PostMapping("forward/block-requests/{port}")
    public ResponseEntity<Void> blockRequests(@PathVariable int port) {
        if (activeRules.containsKey(port)) {
            activeRules.get(port).blockOutput();
        } else {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.ok().build();
    }

    @PostMapping("forward/unblock-requests/{port}")
    public ResponseEntity<Void> unblockRequests(@PathVariable int port) {
        if (activeRules.containsKey(port)) {
            activeRules.get(port).unblockOutput();
        } else {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.ok().build();
    }

    @DeleteMapping("forward/{port}/{connectionId}")
    public ResponseEntity<Void> interruptConnection(@PathVariable int port, @PathVariable String connectionId) {

        if (activeRules.containsKey(port)) {
            activeRules.get(port).interruptConnection(connectionId);
        } else {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.noContent().build();
    }

}
