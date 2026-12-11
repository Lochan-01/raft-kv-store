package com.lochan.raft;

/**
 * One slot in the replicated log: the command plus the TERM (election number) in which the
 * leader received it. The index is the entry's position in the log (1, 2, 3, ...).
 */
public record LogEntry(long term, Command command) { }
