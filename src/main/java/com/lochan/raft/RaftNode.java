package com.lochan.raft;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/**
 * One server in a Raft cluster.
 *
 * <h2>The problem Raft solves</h2>
 * Several servers must hold the SAME data even when some crash or the network breaks.
 * Raft elects one LEADER. Clients send writes to the leader, which appends them to its log and
 * copies (replicates) the log to the FOLLOWERS. Once a MAJORITY has stored an entry, it is
 * COMMITTED: it will never be lost, and every server applies it to its key-value state machine.
 *
 * <h2>Threading model</h2>
 * Every state change runs on ONE event-loop thread per node ({@code loop}). Incoming messages,
 * timers and client requests are all queued onto it. That removes data races inside the node
 * without any locks, which makes this subtle algorithm much easier to get right.
 *
 * <p>Follows the Raft paper (Ongaro &amp; Ousterhout, 2014), sections 5.1 to 5.4.
 */
public final class RaftNode {

    public enum Role { FOLLOWER, CANDIDATE, LEADER }

    /** Timing settings. Election timeout must be much larger than the heartbeat interval. */
    public record Config(int electionMinMs, int electionMaxMs, int heartbeatMs, int maxBatch,
                         BiConsumer<Integer, Long> onBecomeLeader) {
        public static Config defaults() { return new Config(300, 600, 75, 256, (id, term) -> { }); }
        public Config withLeaderListener(BiConsumer<Integer, Long> l) {
            return new Config(electionMinMs, electionMaxMs, heartbeatMs, maxBatch, l);
        }
    }

    /** A read-only picture of the node, for monitoring and tests. */
    public record Status(int id, Role role, long term, int leaderId, long lastLogIndex,
                         long commitIndex, long lastApplied) { }

    private record Pending(long term, CompletableFuture<Result> future) { }

    private final int id;
    private final List<Integer> peers;            // the OTHER nodes
    private final int clusterSize;
    private final Transport transport;
    private final Storage storage;
    private final Config cfg;
    private final ScheduledExecutorService loop;

    // ---- persistent state (saved to Storage before replying) ----
    private long currentTerm;
    private int votedFor;
    private final List<LogEntry> log = new ArrayList<>();   // log.get(0) is a dummy, so real entries start at index 1

    // ---- volatile state ----
    private Role role = Role.FOLLOWER;
    private int leaderId = -1;
    private long commitIndex = 0, lastApplied = 0;
    private final Set<Integer> votes = new HashSet<>();
    private final Map<Integer, Long> nextIndex = new HashMap<>();   // leader: next entry to send to each peer
    private final Map<Integer, Long> matchIndex = new HashMap<>();  // leader: highest entry known stored on each peer
    private final Map<Long, Pending> pending = new HashMap<>();      // log index -> waiting client
    private final StateMachine stateMachine = new StateMachine();
    private final List<LogEntry> appliedLog = new ArrayList<>();      // for tests: what we applied, in order
    private ScheduledFuture<?> electionTimer, heartbeatTimer;
    private boolean replicateScheduled = false;
    private volatile boolean running = false;
    private volatile Status lastStatus;

    public RaftNode(int id, List<Integer> allIds, Transport transport, Storage storage, Config cfg) {
        this.id = id;
        this.peers = allIds.stream().filter(p -> p != id).toList();
        this.clusterSize = allIds.size();
        this.transport = transport;
        this.storage = storage;
        this.cfg = cfg;
        this.loop = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "raft-node-" + id);
            t.setDaemon(true);
            return t;
        });
        Storage.State s = storage.load();
        this.currentTerm = s.currentTerm();
        this.votedFor = s.votedFor();
        log.add(new LogEntry(0, Command.NOOP));     // dummy entry at index 0
        log.addAll(s.log());
        updateStatus();
    }

    // =================================================================== lifecycle
    public void start() {
        running = true;
        loop.execute(this::resetElectionTimer);
    }

    /** Simulates a crash: stop instantly and forget all volatile state. */
    public void stop() {
        running = false;
        loop.shutdownNow();
        pending.values().forEach(p -> p.future().complete(Result.fail("NODE_STOPPED")));
    }

    public boolean isRunning() { return running; }
    public int id() { return id; }

    // =================================================================== public API (thread-safe)
    /** Called by the transport when a message arrives. */
    public void receive(Message m) {
        if (!running) return;
        try {
            loop.execute(() -> { if (running) handle(m); });
        } catch (java.util.concurrent.RejectedExecutionException ignored) {
            // node is shutting down
        }
    }

    /**
     * Submit a client command. Completes when the command is COMMITTED and APPLIED, or right away
     * with NOT_LEADER (plus a hint of who the leader is) if this node is not the leader.
     */
    public CompletableFuture<Result> submit(Command command) {
        CompletableFuture<Result> f = new CompletableFuture<>();
        if (!running) { f.complete(Result.fail("NODE_STOPPED")); return f; }
        try {
            loop.execute(() -> {
                if (role != Role.LEADER) { f.complete(Result.notLeader(leaderId)); return; }
                LogEntry e = new LogEntry(currentTerm, command);
                log.add(e);
                storage.append(List.of(e));
                pending.put(lastIndex(), new Pending(currentTerm, f));
                scheduleReplication();
                if (clusterSize == 1) advanceCommitIndex();
                updateStatus();
            });
        } catch (java.util.concurrent.RejectedExecutionException ex) {
            f.complete(Result.fail("NODE_STOPPED"));
        }
        return f;
    }

    public Status status() { return lastStatus; }

    /** Test helpers: run on the loop thread and wait. */
    public Map<String, String> stateSnapshot() { return onLoop(stateMachine::snapshot); }
    public List<LogEntry> appliedEntries() { return onLoop(() -> new ArrayList<>(appliedLog)); }

    private <T> T onLoop(java.util.concurrent.Callable<T> task) {
        try {
            return loop.submit(task).get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("node " + id + " not responding", e);
        }
    }

    // =================================================================== message dispatch
    private void handle(Message m) {
        // Rule for ALL servers: if anyone has a newer term, we are out of date: become follower.
        if (m.term() > currentTerm) stepDown(m.term());
        switch (m) {
            case Message.RequestVote v -> onRequestVote(v);
            case Message.VoteReply v -> onVoteReply(v);
            case Message.AppendEntries a -> onAppendEntries(a);
            case Message.AppendReply r -> onAppendReply(r);
        }
        updateStatus();
    }

    // =================================================================== leader election
    private void resetElectionTimer() {
        if (electionTimer != null) electionTimer.cancel(false);
        // RANDOM timeout so that nodes rarely time out at the same moment and split the vote
        int ms = ThreadLocalRandom.current().nextInt(cfg.electionMinMs(), cfg.electionMaxMs() + 1);
        electionTimer = loop.schedule(this::onElectionTimeout, ms, TimeUnit.MILLISECONDS);
    }

    private void onElectionTimeout() {
        if (!running || role == Role.LEADER) return;
        // Heard nothing from a leader for too long: try to become leader.
        role = Role.CANDIDATE;
        currentTerm++;
        votedFor = id;
        storage.saveTermAndVote(currentTerm, votedFor);
        leaderId = -1;
        votes.clear();
        votes.add(id);
        updateStatus();
        if (votes.size() > clusterSize / 2) { becomeLeader(); return; }   // 1-node cluster
        for (int p : peers) transport.send(p, new Message.RequestVote(id, currentTerm, lastIndex(), lastTerm()));
        resetElectionTimer();   // if this election fails (split vote), try again later
    }

    private void onRequestVote(Message.RequestVote v) {
        // Election restriction (5.4.1): only vote for a candidate whose log is at least as
        // up-to-date as ours. This guarantees a new leader already has every committed entry.
        boolean logOk = v.lastLogTerm() > lastTerm()
                || (v.lastLogTerm() == lastTerm() && v.lastLogIndex() >= lastIndex());
        boolean grant = v.term() == currentTerm && (votedFor == -1 || votedFor == v.from()) && logOk;
        if (grant) {
            votedFor = v.from();
            storage.saveTermAndVote(currentTerm, votedFor);   // persist BEFORE answering
            resetElectionTimer();
        }
        transport.send(v.from(), new Message.VoteReply(id, currentTerm, grant));
    }

    private void onVoteReply(Message.VoteReply v) {
        if (role != Role.CANDIDATE || v.term() != currentTerm || !v.granted()) return;
        votes.add(v.from());
        if (votes.size() > clusterSize / 2) becomeLeader();          // majority: we won
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = id;
        if (electionTimer != null) electionTimer.cancel(false);
        for (int p : peers) {
            nextIndex.put(p, lastIndex() + 1);
            matchIndex.put(p, 0L);
        }
        // A leader may only count replicas for entries of ITS OWN term (5.4.2). Appending a no-op
        // right away lets it commit (and so learn about) everything older without waiting for a client.
        LogEntry noop = new LogEntry(currentTerm, Command.NOOP);
        log.add(noop);
        storage.append(List.of(noop));
        cfg.onBecomeLeader().accept(id, currentTerm);
        broadcastAppendEntries();
        heartbeatTimer = loop.scheduleAtFixedRate(this::broadcastAppendEntries,
                cfg.heartbeatMs(), cfg.heartbeatMs(), TimeUnit.MILLISECONDS);
        if (clusterSize == 1) advanceCommitIndex();
        updateStatus();
    }

    private void stepDown(long newTerm) {
        if (newTerm > currentTerm) {
            currentTerm = newTerm;
            votedFor = -1;
            storage.saveTermAndVote(currentTerm, votedFor);
        }
        if (role == Role.LEADER && heartbeatTimer != null) heartbeatTimer.cancel(false);
        role = Role.FOLLOWER;
        resetElectionTimer();
    }

    // =================================================================== log replication
    private void scheduleReplication() {
        // Batching: many client commands arriving at once are sent in ONE AppendEntries per peer.
        if (replicateScheduled) return;
        replicateScheduled = true;
        loop.execute(() -> {
            replicateScheduled = false;
            if (role == Role.LEADER) broadcastAppendEntries();
        });
    }

    private void broadcastAppendEntries() {
        if (!running || role != Role.LEADER) return;
        for (int p : peers) sendAppendEntries(p);
    }

    private void sendAppendEntries(int peer) {
        long next = nextIndex.get(peer);
        long prevIndex = next - 1;
        long end = Math.min(lastIndex(), prevIndex + cfg.maxBatch());
        List<LogEntry> entries = new ArrayList<>(log.subList((int) next, (int) end + 1));
        transport.send(peer, new Message.AppendEntries(id, currentTerm, prevIndex, termAt(prevIndex), entries, commitIndex));
    }

    private void onAppendEntries(Message.AppendEntries a) {
        if (a.term() < currentTerm) {                       // message from an old, deposed leader
            transport.send(a.from(), new Message.AppendReply(id, currentTerm, false, 0, 0, -1));
            return;
        }
        if (role != Role.FOLLOWER) stepDown(a.term());      // a candidate hearing from the new leader gives up
        leaderId = a.from();
        resetElectionTimer();                               // the leader is alive

        // Consistency check: our log must contain the entry just before the new ones.
        if (a.prevLogIndex() > lastIndex()) {
            transport.send(a.from(), new Message.AppendReply(id, currentTerm, false, 0, lastIndex() + 1, -1));
            return;
        }
        if (termAt(a.prevLogIndex()) != a.prevLogTerm()) {
            long conflictTerm = termAt(a.prevLogIndex());
            long conflictIndex = a.prevLogIndex();
            while (conflictIndex > 1 && termAt(conflictIndex - 1) == conflictTerm) conflictIndex--;   // first index of that term
            transport.send(a.from(), new Message.AppendReply(id, currentTerm, false, 0, conflictIndex, conflictTerm));
            return;
        }

        // Append new entries. If an existing entry conflicts (same index, different term),
        // delete it and everything after it: the leader's log wins.
        long index = a.prevLogIndex();
        List<LogEntry> toAppend = new ArrayList<>();
        for (LogEntry e : a.entries()) {
            index++;
            if (!toAppend.isEmpty() || index > lastIndex()) {
                toAppend.add(e);
            } else if (termAt(index) != e.term()) {
                truncateFrom(index);
                toAppend.add(e);
            }
        }
        if (!toAppend.isEmpty()) {
            log.addAll(toAppend);
            storage.append(toAppend);                        // persist BEFORE replying success
        }
        long lastNew = a.prevLogIndex() + a.entries().size();
        if (a.leaderCommit() > commitIndex) {
            commitIndex = Math.min(a.leaderCommit(), lastNew);
            applyCommitted();
        }
        transport.send(a.from(), new Message.AppendReply(id, currentTerm, true, lastNew, 0, -1));
    }

    private void onAppendReply(Message.AppendReply r) {
        if (role != Role.LEADER || r.term() != currentTerm) return;
        int p = r.from();
        if (r.success()) {
            if (r.matchIndex() > matchIndex.get(p)) matchIndex.put(p, r.matchIndex());
            nextIndex.put(p, Math.max(nextIndex.get(p), matchIndex.get(p) + 1));
            advanceCommitIndex();
            if (nextIndex.get(p) <= lastIndex()) sendAppendEntries(p);   // still behind: keep streaming
        } else {
            // Fast backup: skip back over the whole conflicting term in one step.
            long next = r.conflictIndex();
            if (r.conflictTerm() != -1) {
                for (long i = lastIndex(); i >= 1; i--) {
                    if (termAt(i) == r.conflictTerm()) { next = i + 1; break; }
                    if (termAt(i) < r.conflictTerm()) break;
                }
            }
            nextIndex.put(p, Math.max(1, Math.min(next, lastIndex() + 1)));
            sendAppendEntries(p);
        }
    }

    /** Leader: an entry is committed once a MAJORITY stores it (and it is from the current term). */
    private void advanceCommitIndex() {
        for (long n = lastIndex(); n > commitIndex; n--) {
            if (termAt(n) != currentTerm) break;             // older terms are committed indirectly
            int count = 1;                                   // the leader itself
            for (int p : peers) if (matchIndex.get(p) >= n) count++;
            if (count > clusterSize / 2) {
                commitIndex = n;
                applyCommitted();
                break;
            }
        }
    }

    private void applyCommitted() {
        while (lastApplied < commitIndex) {
            lastApplied++;
            LogEntry e = log.get((int) lastApplied);
            Result r = stateMachine.apply(e.command());
            appliedLog.add(e);
            Pending p = pending.remove(lastApplied);
            if (p != null) {
                // If a different leader's entry ended up at this index, our client's command was lost.
                p.future().complete(p.term() == e.term() ? r : Result.notLeader(leaderId));
            }
        }
    }

    private void truncateFrom(long index) {
        while (log.size() > index) log.remove(log.size() - 1);
        storage.truncateFrom(index);
        // any client waiting on a removed entry will never see it committed
        pending.entrySet().removeIf(en -> {
            if (en.getKey() >= index) { en.getValue().future().complete(Result.notLeader(leaderId)); return true; }
            return false;
        });
    }

    // =================================================================== helpers
    private long lastIndex() { return log.size() - 1; }
    private long lastTerm() { return log.get(log.size() - 1).term(); }
    private long termAt(long index) { return index <= 0 || index > lastIndex() ? 0 : log.get((int) index).term(); }

    private void updateStatus() {
        lastStatus = new Status(id, role, currentTerm, leaderId, lastIndex(), commitIndex, lastApplied);
    }
}
