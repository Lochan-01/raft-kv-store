package com.lochan.raft;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RaftTest {

    /** Wait until every RUNNING node has applied the same data; return that data. */
    static Map<String, String> awaitConverged(SimCluster c, long timeoutMs) {
        long end = System.currentTimeMillis() + timeoutMs;
        Map<String, String> last = null;
        while (System.currentTimeMillis() < end) {
            List<Map<String, String>> states = new ArrayList<>();
            List<Long> applied = new ArrayList<>();
            for (int id : c.ids) {
                RaftNode n = c.node(id);
                if (!n.isRunning()) continue;
                states.add(n.stateSnapshot());
                applied.add(n.status().lastApplied());
            }
            if (states.stream().distinct().count() == 1 && applied.stream().distinct().count() == 1) return states.get(0);
            last = states.get(0);
            SimCluster.sleep(25);
        }
        fail("nodes did not converge; one node has " + last);
        return null;
    }

    /** SAFETY (State Machine Safety): every node applied exactly the same sequence of entries. */
    static void assertSameAppliedLogs(SimCluster c) {
        List<LogEntry> reference = null;
        for (int id : c.ids) {
            List<LogEntry> mine = c.node(id).appliedEntries();
            if (reference == null) { reference = mine; continue; }
            int n = Math.min(reference.size(), mine.size());
            assertEquals(reference.subList(0, n), mine.subList(0, n), "node " + id + " applied a different log");
        }
    }

    @Test
    void electsExactlyOneLeader() {
        try (SimCluster c = new SimCluster(5)) {
            int leader = c.awaitLeader(3000);
            SimCluster.sleep(500);                              // stays stable with heartbeats
            assertEquals(leader, c.awaitLeader(1000));
            assertNull(c.safetyViolation());
        }
    }

    @Test
    void replicatesWritesToEveryNode() {
        try (SimCluster c = new SimCluster(3)) {
            c.awaitLeader(3000);
            RaftClient client = c.client();
            for (int i = 0; i < 200; i++) assertTrue(client.put("k" + i, "v" + i).ok());
            assertEquals("v42", client.get("k42").value());
            Map<String, String> state = awaitConverged(c, 3000);
            assertEquals(200, state.size());
            assertSameAppliedLogs(c);
        }
    }

    @Test
    void casAndDeleteAndIncr() {
        try (SimCluster c = new SimCluster(3)) {
            c.awaitLeader(3000);
            RaftClient client = c.client();
            client.put("lock", "free");
            assertTrue(client.cas("lock", "free", "taken-by-A").ok());
            Result second = client.cas("lock", "free", "taken-by-B");   // B loses the race
            assertFalse(second.ok());
            assertEquals("taken-by-A", second.value());
            client.incr("n"); client.incr("n"); client.incr("n");
            assertEquals("3", client.get("n").value());
            client.delete("lock");
            assertNull(client.get("lock").value());
        }
    }

    @Test
    void newLeaderAfterLeaderCrash_andNoDataLost() {
        try (SimCluster c = new SimCluster(5)) {
            int oldLeader = c.awaitLeader(3000);
            RaftClient client = c.client();
            for (int i = 0; i < 50; i++) client.put("before" + i, "x");
            c.crash(oldLeader);
            int newLeader = c.awaitLeader(3000);
            assertNotEquals(oldLeader, newLeader);
            for (int i = 0; i < 50; i++) client.put("after" + i, "y");
            assertEquals("x", client.get("before7").value());        // committed data survived
            c.restart(oldLeader);                                     // old leader comes back as a follower and catches up
            Map<String, String> state = awaitConverged(c, 5000);
            assertEquals(100, state.size());
            assertSameAppliedLogs(c);
            assertNull(c.safetyViolation());
        }
    }

    @Test
    void minorityPartitionCannotCommit_andRejoinsCleanly() throws Exception {
        try (SimCluster c = new SimCluster(5)) {
            int oldLeader = c.awaitLeader(3000);
            c.client().put("x", "1");
            // cut the leader + one follower off from the other three
            int buddy = c.ids.stream().filter(i -> i != oldLeader).findFirst().get();
            int[] minority = {oldLeader, buddy};
            int[] majority = c.ids.stream().filter(i -> i != oldLeader && i != buddy).mapToInt(Integer::intValue).toArray();
            c.net.partition(minority, majority);

            // the old leader still accepts the write, but can NEVER commit it without a majority
            CompletableFuture<Result> stuck = c.node(oldLeader).submit(Command.put("x", "minority-write", 999, 1));
            SimCluster.sleep(800);
            assertFalse(stuck.isDone(), "a minority must not be able to commit");

            // the majority side elects its own leader and keeps working
            RaftClient majorityClient = new RaftClient(
                    java.util.Arrays.stream(majority).boxed().toList(), c::node);
            assertTrue(majorityClient.put("x", "majority-write").ok());

            c.net.heal();
            // the old leader sees the higher term, steps down, and its uncommitted write is thrown away
            Result r = stuck.get(5, TimeUnit.SECONDS);
            assertTrue(r.isNotLeader(), "uncommitted write must fail, got " + r);
            Map<String, String> state = awaitConverged(c, 5000);
            assertEquals("majority-write", state.get("x"));
            assertSameAppliedLogs(c);
            assertNull(c.safetyViolation());
        }
    }

    @Test
    void wholeClusterRestartKeepsData() {
        try (SimCluster c = new SimCluster(3)) {
            c.awaitLeader(3000);
            RaftClient client = c.client();
            for (int i = 0; i < 30; i++) client.put("k" + i, "v" + i);
            for (int id : c.ids) c.crash(id);                          // power cut!
            for (int id : c.ids) c.restart(id);
            c.awaitLeader(3000);
            assertEquals("v29", c.client().get("k29").value());
            assertEquals(30, awaitConverged(c, 3000).size());
        }
    }

    @Test
    void retriedCommandIsAppliedExactlyOnce() {
        try (SimCluster c = new SimCluster(3)) {
            int leader = c.awaitLeader(3000);
            Command incr = Command.incr("counter", 4242, 1);
            // the client "didn't get the answer" and sends the same request 3 times
            for (int i = 0; i < 3; i++) assertEquals("1", c.node(leader).submit(incr).join().value());
            assertEquals("1", c.client().get("counter").value());
        }
    }

    @Test
    void chaos_randomCrashesPartitionsAndDrops_stayConsistent() throws Exception {
        try (SimCluster c = new SimCluster(5)) {
            c.net.setDropRate(0.05);                                   // 5% of all messages lost
            c.net.setDelay(1, 15);                                     // and reordered
            c.awaitLeader(5000);
            AtomicBoolean stop = new AtomicBoolean(false);
            AtomicInteger acknowledged = new AtomicInteger();
            ExecutorService pool = Executors.newFixedThreadPool(4);
            List<Future<?>> clients = new ArrayList<>();
            for (int w = 0; w < 4; w++) {
                clients.add(pool.submit(() -> {
                    RaftClient client = c.client();
                    while (!stop.get()) {
                        if (client.incr("total").ok()) acknowledged.incrementAndGet();
                    }
                    return null;
                }));
            }
            // the "chaos monkey": 6 seconds of random failures
            long end = System.currentTimeMillis() + 6000;
            while (System.currentTimeMillis() < end) {
                int victim = c.ids.get(ThreadLocalRandom.current().nextInt(c.ids.size()));
                switch (ThreadLocalRandom.current().nextInt(3)) {
                    case 0 -> { c.crash(victim); SimCluster.sleep(400); c.restart(victim); }
                    case 1 -> { c.net.partition(new int[]{victim}, c.ids.stream().filter(i -> i != victim).mapToInt(i -> i).toArray());
                                SimCluster.sleep(500); c.net.heal(); }
                    default -> SimCluster.sleep(300);
                }
            }
            stop.set(true);
            for (Future<?> f : clients) f.get(30, TimeUnit.SECONDS);
            pool.shutdown();
            c.net.setDropRate(0);
            for (int id : c.ids) c.restart(id);
            c.awaitLeader(5000);
            c.client().put("final", "write");                         // make sure everything is committed
            Map<String, String> state = awaitConverged(c, 10_000);
            // every acknowledged increment was applied EXACTLY once: no loss, no duplicates
            assertEquals(String.valueOf(acknowledged.get()), state.get("total"));
            assertTrue(acknowledged.get() > 50, "too little progress: " + acknowledged.get());
            assertSameAppliedLogs(c);
            assertNull(c.safetyViolation());
            System.out.printf("chaos test: %d increments acknowledged, %d messages sent, %d dropped%n",
                    acknowledged.get(), c.net.sent.get(), c.net.dropped.get());
        }
    }

    @Test
    void fileStorageSurvivesReopenAndTornWrite(@TempDir Path dir) throws Exception {
        FileStorage s = new FileStorage(dir, true);
        s.load();
        s.saveTermAndVote(7, 3);
        s.append(List.of(new LogEntry(1, Command.put("a", "1", 1, 1)), new LogEntry(2, Command.put("b", "2", 1, 2)),
                new LogEntry(2, Command.put("c", "3", 1, 3))));
        s.truncateFrom(3);                                            // drop "c"
        s.close();
        // simulate a crash in the middle of writing a record: append garbage bytes
        java.nio.file.Files.write(dir.resolve("raft.log"), new byte[]{0, 0, 0, 50, 1, 2, 3},
                java.nio.file.StandardOpenOption.APPEND);
        FileStorage again = new FileStorage(dir, true);
        Storage.State st = again.load();
        assertEquals(7, st.currentTerm());
        assertEquals(3, st.votedFor());
        assertEquals(2, st.log().size());
        assertEquals("b", st.log().get(1).command().key());
        again.close();
    }

    @Test
    void codecRoundTrip() {
        Message m = new Message.AppendEntries(2, 9, 41, 8,
                List.of(new LogEntry(9, Command.cas("k", null, "v", 5, 6))), 40);
        assertEquals(m, Codec.decode(Codec.encode(m)));
        Message v = new Message.AppendReply(3, 9, false, 0, 12, 7);
        assertEquals(v, Codec.decode(Codec.encode(v)));
    }
}
