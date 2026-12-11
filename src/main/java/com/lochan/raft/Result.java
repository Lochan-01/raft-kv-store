package com.lochan.raft;

/** The answer to a client command. {@code leaderHint} tells the client where to retry (-1 = unknown). */
public record Result(boolean ok, String value, String error, int leaderHint) {

    public static Result ok(String value) { return new Result(true, value, null, -1); }
    public static Result fail(String error) { return new Result(false, null, error, -1); }
    public static Result notLeader(int leaderHint) { return new Result(false, null, "NOT_LEADER", leaderHint); }

    public boolean isNotLeader() { return "NOT_LEADER".equals(error); }
}
