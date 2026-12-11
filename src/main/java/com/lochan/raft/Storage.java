package com.lochan.raft;

import java.util.List;

/**
 * Raft's durable state. It MUST survive crashes, and must be saved BEFORE the node answers a
 * message. Otherwise a node could vote twice in one term after a reboot, or forget log entries
 * it already promised to keep. Either would break safety.
 *
 *   currentTerm, votedFor  : so a node never votes twice in the same term
 *   log                    : the replicated commands
 */
public interface Storage {

    record State(long currentTerm, int votedFor, List<LogEntry> log) { }

    /** Read everything back after a (re)start. */
    State load();

    void saveTermAndVote(long term, int votedFor);

    /** Append entries at the end of the log. The first one gets index = current size + 1. */
    void append(List<LogEntry> entries);

    /** Delete the entry at {@code index} and everything after it (conflict repair). */
    void truncateFrom(long index);
}
