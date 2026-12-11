# Project 1: Distributed Key-Value Store with Raft Consensus (Java 21)

A database that runs on **3 or 5 computers at once** and keeps working when one of them crashes.
It uses **Raft**, the consensus algorithm behind etcd (Kubernetes' brain), Consul, CockroachDB
and TiKV. Everything is written from scratch in plain Java 21, with no frameworks and no libraries
(only JUnit for tests).

---

## 1. The problem, in easy words

If your data lives on **one** server and that server dies, your app is down. So we keep a copy on
3 servers. But copies create a new problem: **how do 3 servers agree on the same data, in the same
order, when messages get lost and servers crash at random moments?**

Example: two clients write `x = 1` and `x = 2` at the same time. Server A sees them as 1,2 and
server B sees them as 2,1. Now A says x=2 and B says x=1, and the data is corrupted.

**Raft solves this.** The servers elect one **leader**. Every write goes through the leader, which puts it
into a numbered **log** (entry 1, entry 2, ...) and copies the log to the others. An entry is
**committed** (final) once a **majority** (2 of 3, or 3 of 5) has saved it. Every server applies
the committed entries in the same order, so they all end up with identical data.

Why a majority? Any two majorities overlap in at least one server. So a newly elected leader
always knows about every committed write, and committed data can never be lost.

---

## 2. How it works, step by step

### 2.1 Leader election
- Each server starts as a **follower** and waits to hear from a leader.
- If it hears nothing for a random 300–600 ms (the **election timeout**), it becomes a
  **candidate**, increases the **term** number (like an election year), and asks the others for votes.
- A server gives **one vote per term**, and only to a candidate whose log is **at least as
  up to date** as its own (the *election restriction*). This keeps out-of-date servers from becoming leader.
- Whoever gets a majority becomes the **leader** and sends heartbeats every 75 ms so nobody else
  starts an election.
- Timeouts are **random**, so two servers rarely start an election at the same moment (no endless ties).

### 2.2 Log replication
- A client sends `PUT user:1 = Asha` to the leader.
- The leader appends it to its log and sends `AppendEntries` to the followers.
- Each follower checks: *"Does my log match yours just before this entry?"* If not, it refuses,
  and the leader backs up and resends. Our version uses **fast backup** (the follower says which
  term conflicts), so a server that is far behind catches up in a few round trips instead of one per entry.
- Once a majority has the entry, the leader marks it committed, applies it to the **state
  machine** (the actual key-value map), and answers the client.
- Many client requests are **batched** into one message (up to 256 entries), which is a big part
  of the throughput.

### 2.3 Safety details (the parts interviewers ask about)
| Rule | Why it matters |
|---|---|
| A leader only commits entries from its **own term** by counting replicas | Avoids the famous "Figure 8" bug in the Raft paper, where an old entry looks committed but gets overwritten |
| A new leader writes a **no-op** entry first | Lets it commit everything from earlier terms quickly and safely |
| `currentTerm` and `votedFor` are saved to disk **before** replying | Without this, a server could restart and vote twice in the same term, giving two leaders |
| A client request is answered only after its entry is committed **in the same term** | If leadership changed, the client gets "retry" instead of a false "OK" |

### 2.4 Exactly-once writes
Networks fail *after* a request arrives but *before* the reply gets back. The client then retries,
and a naive server would apply `INCR counter` twice. Every client request carries
`(clientId, sequenceNumber)`; the state machine remembers the last sequence number per client and
**ignores duplicates** (it returns the saved answer instead). The chaos test proves it: the final
counter equals exactly the number of increments that were acknowledged.

### 2.5 Durability: the file storage
- `raft.log`: each record is `[length][CRC32 checksum][data]`. If the power goes out halfway
  through a write, the last record is incomplete or its checksum fails. On restart we **cut off
  the torn tail** and keep everything before it.
- `meta`: term and vote, written to a temp file and then **atomically renamed**, so it is either
  the old version or the new one and never a half-written mix.
- An optional `fsync` makes every write survive power loss (slower but safest).

---

## 3. Code map

`src/main/java/com/lochan/raft/`

| File | What it does |
|---|---|
| `RaftNode.java` | **The core.** Election, replication, commit rules. Runs on a single-threaded event loop, so there are no data races inside Raft logic |
| `Message.java` | The 4 RPCs: RequestVote, VoteReply, AppendEntries, AppendReply (Java *sealed* interface + records) |
| `LogEntry.java`, `Command.java`, `Result.java` | A log entry = (term, command). Commands: PUT, GET, DELETE, CAS (compare-and-set), INCR, NOOP |
| `StateMachine.java` | The key-value map + duplicate detection |
| `Storage.java`, `MemoryStorage.java`, `FileStorage.java` | Where the log and term/vote are saved (memory for tests, disk for real) |
| `Codec.java` | Turns messages into compact bytes and back |
| `Transport.java`, `HttpTransport.java` | How nodes talk: an interface, plus a real HTTP implementation |
| `SimNetwork.java` | A **fake network for tests**: drops messages, adds random delay, cuts the cluster in two (partitions) |
| `SimCluster.java` | Starts N nodes on the fake network and checks "at most one leader per term" all the time |
| `RaftClient.java` | Finds the leader, retries with the same sequence number on failure |
| `RaftServer.java` | Runs one node as a real process with an HTTP API |
| `Benchmark.java` | Failover-time and throughput measurements |

---

## 4. Tests (10 of 10 passing, stable across repeated runs)

`src/test/java/com/lochan/raft/RaftTest.java`

1. **Elects exactly one leader**
2. **Replicates 200 keys** to every node
3. **CAS, DELETE and INCR** behave correctly
4. **Leader crash**: a new leader takes over, no data lost
5. **Minority partition cannot commit**: a leader cut off with 1 of 5 nodes can't accept writes (no split-brain)
6. **Full cluster restart** from disk
7. **Exactly-once**: retried requests are not applied twice
8. **Chaos test**: 5 nodes, 5% of messages dropped, 1–15 ms random delays, random crashes and
   partitions for 6 seconds while clients keep incrementing a counter. Afterwards all nodes agree,
   and the counter equals the number of acknowledged increments (about 500–600 per run).
9. **Torn write** in the log file is detected and cut off
10. **Codec round trip** of every message type

---

## 5. Results (measured on my laptop: 4-core Windows 11, Java 21)

| Measurement | Result |
|---|---|
| **Leader failover time** (5 nodes, 30 trials: kill the leader, time until a new one is elected) | **median 282 ms**, p95 530 ms, max 687 ms |
| **Write throughput** (3 nodes, 32 concurrent clients, in-process network) | **11,139 writes/sec**, p50 latency 1.6 ms, p99 15.6 ms |
| Real 3-process HTTP cluster | Killed the leader, a new leader was elected, no data lost, the restarted node caught up |

Benchmark numbers depend on the machine; run `Benchmark` yourself to get yours.

---

## 6. How to run it

Needs **Java 21** (`java -version`). No Maven or Gradle needed.

```bash
bash build.sh                 # compile + run the 10 tests + build raft-kv.jar
java -cp raft-kv.jar com.lochan.raft.Benchmark      # failover + throughput numbers
```

**A real 3-node cluster** on your machine (ports 9001-9003):
```bash
bash scripts/start-cluster.sh          # Windows: scripts\start-cluster.bat

curl -L -X PUT localhost:9001/kv/city -d Mysuru   # any node works: followers redirect (307) to the leader, -L follows
curl -L localhost:9002/kv/city                    # -> Mysuru
curl -L -X POST localhost:9001/incr/visits
curl         localhost:9003/status                # role, term, leader, commitIndex

# kill the leader process (see /status), wait ~0.5 s, and the other two keep serving.
bash scripts/stop-cluster.sh
```

---

## 7. What to say in an interview

- **"Why Raft and not just a primary with backups?"** Plain primary-backup needs someone outside to decide who
  the primary is. Raft makes the decision inside the cluster with majority voting, so it survives any minority of failures.
- **"What does the CAP theorem mean here?"** This system picks **C**onsistency: during a partition,
  the minority side refuses writes instead of accepting conflicting ones (test 5 proves this).
- **"How would you scale it?"** Shard the keys across many Raft groups (TiKV/CockroachDB style),
  add log compaction with snapshots, and serve reads with leader leases or ReadIndex.
- **Honest limits:** no snapshotting or log compaction yet (the log grows forever), no membership changes,
  and reads go through the log (correct but slower than lease reads).
