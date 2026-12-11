package com.lochan.raft;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * An in-process "network" for testing distributed failures on one machine.
 * It can:
 *   - delay every message by a random amount (so messages arrive out of order)
 *   - DROP a percentage of messages
 *   - PARTITION the cluster: nodes in different groups cannot talk to each other
 *   - crash nodes (messages to a stopped node are lost)
 */
public class SimNetwork {

    private final Map<Integer, RaftNode> nodes = new ConcurrentHashMap<>();
    private final Map<Integer, Integer> group = new ConcurrentHashMap<>();   // node -> partition group
    private final ScheduledExecutorService wire = Executors.newScheduledThreadPool(2, r -> {
        Thread t = new Thread(r, "sim-network");
        t.setDaemon(true);
        return t;
    });
    private volatile double dropRate = 0;
    private volatile int minDelayMs = 1, maxDelayMs = 5;
    public final AtomicLong sent = new AtomicLong(), dropped = new AtomicLong();

    public void register(RaftNode node) { nodes.put(node.id(), node); }

    /** The Transport a node uses to send: it "puts the message on the wire". */
    public Transport transportFor(int from) {
        return (to, msg) -> {
            sent.incrementAndGet();
            if (!canTalk(from, to) || ThreadLocalRandom.current().nextDouble() < dropRate) {
                dropped.incrementAndGet();
                return;
            }
            Runnable deliver = () -> {
                RaftNode target = nodes.get(to);
                if (target != null && canTalk(from, to)) target.receive(msg);   // re-check: partition may have started
            };
            if (maxDelayMs == 0) { wire.execute(deliver); return; }            // zero-latency mode (benchmarks)
            wire.schedule(deliver, ThreadLocalRandom.current().nextInt(minDelayMs, maxDelayMs + 1), TimeUnit.MILLISECONDS);
        };
    }

    private boolean canTalk(int a, int b) {
        return group.getOrDefault(a, 0).equals(group.getOrDefault(b, 0));
    }

    /** partition(new int[]{1,2}, new int[]{3,4,5}) -> {1,2} and {3,4,5} can't reach each other. */
    public void partition(int[]... groups) {
        for (int g = 0; g < groups.length; g++) for (int n : groups[g]) group.put(n, g + 1);
    }

    public void heal() { group.clear(); }

    public void setDropRate(double rate) { this.dropRate = rate; }

    public void setDelay(int minMs, int maxMs) { this.minDelayMs = minMs; this.maxDelayMs = maxMs; }

    public void shutdown() { wire.shutdownNow(); }
}
