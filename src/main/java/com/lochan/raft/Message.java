package com.lochan.raft;

import java.util.List;

/**
 * The 4 messages of the Raft protocol (2 requests + their replies).
 * Every message carries the sender id and the sender's current term.
 */
public sealed interface Message {

    int from();
    long term();

    /** A candidate asks for a vote. Its log info lets voters refuse candidates with out-of-date logs. */
    record RequestVote(int from, long term, long lastLogIndex, long lastLogTerm) implements Message { }

    record VoteReply(int from, long term, boolean granted) implements Message { }

    /**
     * Sent by the leader. With entries it replicates the log; with no entries it is a HEARTBEAT
     * that tells followers "I am still alive, don't start an election".
     * prevLogIndex/prevLogTerm let the follower check its log matches the leader's up to that point.
     */
    record AppendEntries(int from, long term, long prevLogIndex, long prevLogTerm,
                         List<LogEntry> entries, long leaderCommit) implements Message { }

    /**
     * Follower's answer. On failure, conflictIndex/conflictTerm let the leader jump back a whole
     * term at once instead of one entry at a time (the "fast backup" optimisation).
     */
    record AppendReply(int from, long term, boolean success, long matchIndex,
                       long conflictIndex, long conflictTerm) implements Message { }
}
