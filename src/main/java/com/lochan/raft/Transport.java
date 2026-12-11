package com.lochan.raft;

/**
 * How nodes talk to each other. Two implementations:
 * {@link SimNetwork} (in-process, can drop/delay messages and cut the network for tests) and
 * {@link HttpTransport} (real HTTP between processes).
 * Sending is fire-and-forget: Raft itself copes with lost, delayed or duplicated messages.
 */
public interface Transport {
    void send(int to, Message message);
}
