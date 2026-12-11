package com.lochan.raft;

import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * The key-value "database" that the Raft log drives. Raft guarantees every server applies the
 * same commands in the same order, so every server's StateMachine holds exactly the same data.
 * Only the node's event-loop thread touches it, so it needs no locks.
 */
public class StateMachine {

    private final Map<String, String> data = new HashMap<>();
    private record LastReply(long seq, Result result) { }
    private final Map<Long, LastReply> lastReplyByClient = new HashMap<>();   // for exactly-once

    public Result apply(Command c) {
        if (c.op() == Command.Op.NOOP) return Result.ok(null);
        if (c.clientId() != 0) {
            LastReply last = lastReplyByClient.get(c.clientId());
            if (last != null && c.seq() <= last.seq()) {
                // a retry of something we already did: answer again, do NOT apply again
                return c.seq() == last.seq() ? last.result() : Result.fail("STALE_REQUEST");
            }
        }
        Result r = switch (c.op()) {
            case PUT -> { data.put(c.key(), c.value()); yield Result.ok(c.value()); }
            case GET -> Result.ok(data.get(c.key()));
            case DELETE -> Result.ok(data.remove(c.key()));
            case CAS -> {
                String current = data.get(c.key());
                boolean matches = c.expected() == null ? current == null : c.expected().equals(current);
                if (matches) { data.put(c.key(), c.value()); yield Result.ok(c.value()); }
                yield new Result(false, current, "CAS_MISMATCH", -1);
            }
            case INCR -> {
                long next;
                try {
                    next = Long.parseLong(data.getOrDefault(c.key(), "0")) + 1;
                } catch (NumberFormatException e) {
                    yield Result.fail("NOT_AN_INTEGER");
                }
                data.put(c.key(), Long.toString(next));
                yield Result.ok(Long.toString(next));
            }
            case NOOP -> Result.ok(null);
        };
        if (c.clientId() != 0) lastReplyByClient.put(c.clientId(), new LastReply(c.seq(), r));
        return r;
    }

    public Map<String, String> snapshot() {
        return new TreeMap<>(data);
    }
}
