package com.lochan.raft;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;

/**
 * A client that hides failures: it finds the leader, retries on timeouts or "not leader" answers,
 * and keeps the SAME (clientId, seq) on every retry so a command is never applied twice.
 */
public class RaftClient {

    private static final java.util.concurrent.atomic.AtomicLong NEXT_ID = new java.util.concurrent.atomic.AtomicLong(1);

    private final List<Integer> ids;
    private final IntFunction<RaftNode> nodeById;
    private final long clientId = NEXT_ID.getAndIncrement();
    private long seq = 0;
    private int leaderGuess = -1;

    public RaftClient(List<Integer> ids, IntFunction<RaftNode> nodeById) {
        this.ids = ids;
        this.nodeById = nodeById;
    }

    public long clientId() { return clientId; }

    public Result put(String k, String v) { return run(Command.put(k, v, clientId, ++seq)); }
    public Result get(String k) { return run(Command.get(k, clientId, ++seq)); }
    public Result delete(String k) { return run(Command.delete(k, clientId, ++seq)); }
    public Result cas(String k, String expected, String v) { return run(Command.cas(k, expected, v, clientId, ++seq)); }
    public Result incr(String k) { return run(Command.incr(k, clientId, ++seq)); }

    /** Keep trying (for up to timeoutMs) until a leader commits the command. */
    public Result run(Command c) { return run(c, 20_000); }

    public Result run(Command c, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            int target = leaderGuess != -1 ? leaderGuess : ids.get(ThreadLocalRandom.current().nextInt(ids.size()));
            RaftNode node = nodeById.apply(target);
            if (node == null || !node.isRunning()) { leaderGuess = -1; pause(); continue; }
            try {
                Result r = node.submit(c).get(1000, TimeUnit.MILLISECONDS);
                if (r.isNotLeader() || "NODE_STOPPED".equals(r.error())) {
                    leaderGuess = r.leaderHint() != target ? r.leaderHint() : -1;
                    if (leaderGuess == -1) pause();
                    continue;
                }
                leaderGuess = target;
                return r;
            } catch (Exception timeout) {
                leaderGuess = -1;                       // leader may be partitioned away: try someone else
            }
        }
        throw new IllegalStateException("cluster unavailable for " + timeoutMs + " ms");
    }

    private static void pause() {
        try { Thread.sleep(20); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
