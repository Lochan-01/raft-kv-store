package com.lochan.raft;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Two measurements on the in-process simulated network:
 *  1. FAILOVER: crash the leader -> how long until a new leader has committed a write?
 *  2. THROUGHPUT (zero network delay, so it measures the algorithm itself): 32 concurrent clients writing to a 3-node cluster -> committed writes/sec and latency.
 * Run:  java -cp out com.lochan.raft.Benchmark
 */
public class Benchmark {

    public static void main(String[] args) throws Exception {
        failover(30);
        throughput(3, 32, 5000);
    }

    static void failover(int trials) {
        List<Long> times = new ArrayList<>();
        try (SimCluster c = new SimCluster(5)) {
            RaftClient client = c.client();
            for (int t = 0; t < trials; t++) {
                int leader = c.awaitLeader(5000);
                client.put("warm", "up");
                long t0 = System.nanoTime();
                c.crash(leader);
                client.put("after-crash-" + t, "ok");                 // blocks until a NEW leader commits it
                times.add((System.nanoTime() - t0) / 1_000_000);
                c.restart(leader);
                SimCluster.sleep(300);
            }
        }
        Collections.sort(times);
        System.out.printf("FAILOVER (5 nodes, election timeout 150-300 ms, %d trials): median %d ms | p95 %d ms | max %d ms%n",
                trials, times.get(times.size() / 2), times.get((int) (times.size() * 0.95)), times.get(times.size() - 1));
    }

    static void throughput(int nodes, int clients, long durationMs) throws Exception {
        try (SimCluster c = new SimCluster(nodes)) {
            c.net.setDelay(0, 0);   // measure Raft itself, not the (15 ms-granular) Windows timer used for fake delays
            c.awaitLeader(5000);
            AtomicBoolean stop = new AtomicBoolean();
            ExecutorService pool = Executors.newFixedThreadPool(clients);
            List<Future<List<Long>>> futures = new ArrayList<>();
            for (int i = 0; i < clients; i++) {
                final int w = i;
                futures.add(pool.submit(() -> {
                    RaftClient client = c.client();
                    List<Long> lat = new ArrayList<>();
                    int n = 0;
                    while (!stop.get()) {
                        long s = System.nanoTime();
                        client.put("w" + w + "-" + (n++ % 1000), "value");
                        lat.add(System.nanoTime() - s);
                    }
                    return lat;
                }));
            }
            long start = System.nanoTime();
            Thread.sleep(durationMs);
            stop.set(true);
            List<Long> all = new ArrayList<>();
            for (Future<List<Long>> f : futures) all.addAll(f.get());
            pool.shutdown();
            double secs = (System.nanoTime() - start) / 1e9;
            Collections.sort(all);
            System.out.printf("THROUGHPUT (%d nodes, %d clients, every write committed by a majority): %,.0f writes/sec | latency p50 %.1f ms | p99 %.1f ms%n",
                    nodes, clients, all.size() / secs, all.get(all.size() / 2) / 1e6, all.get((int) (all.size() * 0.99)) / 1e6);
        }
    }
}
