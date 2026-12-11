package com.lochan.raft;

/**
 * One client operation. Every command goes through the Raft log, so all servers apply the
 * same commands in the same order and end up with the same data.
 *
 * <p>{@code clientId} + {@code seq} give each request a unique number. If a client retries a
 * request (for example because the leader crashed before answering), the state machine notices
 * it has already applied that (clientId, seq) and returns the saved answer instead of applying
 * it twice. That gives "exactly-once" behaviour even though the network is "at-least-once".
 */
public record Command(Op op, String key, String value, String expected, long clientId, long seq) {

    public enum Op { NOOP, PUT, GET, DELETE, CAS, INCR }

    public static final Command NOOP = new Command(Op.NOOP, "", null, null, 0, 0);

    public static Command put(String key, String value, long clientId, long seq) {
        return new Command(Op.PUT, key, value, null, clientId, seq);
    }
    public static Command get(String key, long clientId, long seq) {
        return new Command(Op.GET, key, null, null, clientId, seq);
    }
    public static Command delete(String key, long clientId, long seq) {
        return new Command(Op.DELETE, key, null, null, clientId, seq);
    }
    /** Compare-and-set: change the value only if it currently equals {@code expected}. */
    public static Command cas(String key, String expected, String value, long clientId, long seq) {
        return new Command(Op.CAS, key, value, expected, clientId, seq);
    }
    public static Command incr(String key, long clientId, long seq) {
        return new Command(Op.INCR, key, null, null, clientId, seq);
    }
}
