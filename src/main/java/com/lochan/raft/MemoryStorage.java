package com.lochan.raft;

import java.util.ArrayList;
import java.util.List;

/**
 * Storage that lives in memory but OUTSIDE the node object, so when a test "crashes" a node and
 * builds a new one with the same MemoryStorage, the state survives, just like a disk would.
 */
public class MemoryStorage implements Storage {

    private long term;
    private int votedFor = -1;
    private final List<LogEntry> log = new ArrayList<>();

    @Override public synchronized State load() { return new State(term, votedFor, new ArrayList<>(log)); }

    @Override public synchronized void saveTermAndVote(long term, int votedFor) {
        this.term = term;
        this.votedFor = votedFor;
    }

    @Override public synchronized void append(List<LogEntry> entries) { log.addAll(entries); }

    @Override public synchronized void truncateFrom(long index) {
        while (log.size() >= index) log.remove(log.size() - 1);
    }
}
