package com.lochan.raft;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;

/**
 * N Raft nodes on a {@link SimNetwork}, all in one process. Used by the tests and the benchmark.
 * It also checks the most important SAFETY rule while running: at most ONE leader per term.
 */
public class SimCluster implements AutoCloseable {

    public final SimNetwork net = new SimNetwork();
    public final List<Integer> ids;
    private final Map<Integer, RaftNode> nodes = new ConcurrentHashMap<>();
    private final Map<Integer, Storage> storages = new ConcurrentHashMap<>();
    private final Map<Long, Integer> leaderOfTerm = new ConcurrentHashMap<>();
    private volatile String safetyViolation = null;
    private final RaftNode.Config cfg;

    public SimCluster(int n) { this(n, new RaftNode.Config(150, 300, 40, 256, (a, b) -> { })); }

    public SimCluster(int n, RaftNode.Config base) {
        this.ids = IntStream.rangeClosed(1, n).boxed().toList();
        this.cfg = base.withLeaderListener((id, term) -> {
            Integer prev = leaderOfTerm.putIfAbsent(term, id);
            if (prev != null && prev != id) safetyViolation = "two leaders in term " + term + ": " + prev + " and " + id;
        });
        for (int id : ids) storages.put(id, new MemoryStorage());
        for (int id : ids) startNode(id);
    }

    private void startNode(int id) {
        RaftNode node = new RaftNode(id, ids, net.transportFor(id), storages.get(id), cfg);
        nodes.put(id, node);
        net.register(node);
        node.start();
    }

    public RaftNode node(int id) { return nodes.get(id); }

    /** Crash a node: all volatile state is lost, storage survives. */
    public void crash(int id) { nodes.get(id).stop(); }

    /** Reboot a crashed node from its storage. */
    public void restart(int id) {
        if (nodes.get(id).isRunning()) return;
        startNode(id);
    }

    public RaftClient client() { return new RaftClient(ids, this::node); }

    /** Wait until exactly one running node believes it is leader in the highest term; return it. */
    public int awaitLeader(long timeoutMs) {
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            List<RaftNode.Status> leaders = new ArrayList<>();
            for (RaftNode n : nodes.values()) {
                if (n.isRunning() && n.status().role() == RaftNode.Role.LEADER) leaders.add(n.status());
            }
            if (!leaders.isEmpty()) {
                RaftNode.Status best = leaders.stream().max((a, b) -> Long.compare(a.term(), b.term())).get();
                long sameTerm = leaders.stream().filter(s -> s.term() == best.term()).count();
                if (sameTerm == 1) return best.id();
            }
            sleep(10);
        }
        throw new IllegalStateException("no leader elected within " + timeoutMs + " ms");
    }

    public String safetyViolation() { return safetyViolation; }

    public static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    @Override
    public void close() {
        nodes.values().forEach(n -> { if (n.isRunning()) n.stop(); });
        net.shutdown();
    }
}
