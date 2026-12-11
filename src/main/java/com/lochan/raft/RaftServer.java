package com.lochan.raft;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runs ONE Raft node as a real server process with an HTTP API.
 *
 * <pre>
 * java -cp out com.lochan.raft.RaftServer &lt;id&gt; &lt;id=host:port,...&gt; [dataDir]
 * e.g. java -cp out com.lochan.raft.RaftServer 1 1=localhost:9001,2=localhost:9002,3=localhost:9003
 *
 * Client API (send to ANY node; followers redirect you to the leader with HTTP 307):
 *   PUT    /kv/{key}   body = value
 *   GET    /kv/{key}
 *   DELETE /kv/{key}
 *   POST   /incr/{key}
 *   GET    /status     -> role, term, leader, log/commit index
 * Internal:  POST /raft  (Raft messages between nodes)
 * </pre>
 */
public class RaftServer {

    private static final AtomicLong SEQ = new AtomicLong();

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("usage: RaftServer <id> <id=host:port,...> [dataDir]");
            System.exit(1);
        }
        int id = Integer.parseInt(args[0]);
        Map<Integer, String> addresses = new LinkedHashMap<>();
        for (String part : args[1].split(",")) {
            String[] kv = part.split("=");
            addresses.put(Integer.parseInt(kv[0].trim()), kv[1].trim());
        }
        Path dataDir = Path.of(args.length > 2 ? args[2] : "data/node-" + id);
        int port = Integer.parseInt(addresses.get(id).split(":")[1]);

        RaftNode node = new RaftNode(id, new ArrayList<>(addresses.keySet()), new HttpTransport(addresses),
                new FileStorage(dataDir, true),
                RaftNode.Config.defaults().withLeaderListener((n, term) ->
                        System.out.printf("[node %d] *** became LEADER for term %d ***%n", n, term)));
        long clientId = 1_000_000L * id + System.currentTimeMillis() % 1_000_000;   // this gateway's client id

        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        server.createContext("/raft", ex -> {
            node.receive(Codec.decode(ex.getRequestBody().readAllBytes()));
            reply(ex, 204, "");
        });

        server.createContext("/status", ex -> {
            RaftNode.Status s = node.status();
            reply(ex, 200, String.format(
                    "{\"id\":%d,\"role\":\"%s\",\"term\":%d,\"leader\":%d,\"lastLogIndex\":%d,\"commitIndex\":%d,\"lastApplied\":%d}%n",
                    s.id(), s.role(), s.term(), s.leaderId(), s.lastLogIndex(), s.commitIndex(), s.lastApplied()));
        });

        server.createContext("/kv/", ex -> handleClient(ex, node, addresses, clientId, "/kv/"));
        server.createContext("/incr/", ex -> handleClient(ex, node, addresses, clientId, "/incr/"));

        server.start();
        node.start();
        System.out.printf("[node %d] listening on :%d, peers %s, data in %s%n", id, port, addresses, dataDir.toAbsolutePath());
    }

    private static void handleClient(HttpExchange ex, RaftNode node, Map<Integer, String> addresses,
                                     long clientId, String prefix) throws IOException {
        String key = URLDecoder.decode(ex.getRequestURI().getPath().substring(prefix.length()), StandardCharsets.UTF_8);
        if (key.isEmpty() || key.contains(" ")) { reply(ex, 400, "invalid key\n"); return; }
        long seq = SEQ.incrementAndGet();
        Command cmd = switch (prefix + ex.getRequestMethod()) {
            case "/kv/GET" -> Command.get(key, clientId, seq);
            case "/kv/PUT" -> Command.put(key, new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8), clientId, seq);
            case "/kv/DELETE" -> Command.delete(key, clientId, seq);
            case "/incr/POST" -> Command.incr(key, clientId, seq);
            default -> null;
        };
        if (cmd == null) { reply(ex, 405, "method not allowed\n"); return; }
        Result r;
        try {
            r = node.submit(cmd).get(3, TimeUnit.SECONDS);
        } catch (Exception e) {
            reply(ex, 503, "timeout: no majority available\n");
            return;
        }
        if (r.isNotLeader()) {
            if (r.leaderHint() > 0 && addresses.containsKey(r.leaderHint())) {
                ex.getResponseHeaders().add("Location", "http://" + addresses.get(r.leaderHint()) + ex.getRequestURI());
                reply(ex, 307, "not the leader, try node " + r.leaderHint() + "\n");     // curl -L follows this
            } else {
                reply(ex, 503, "no leader elected yet, retry\n");
            }
            return;
        }
        if (!r.ok()) { reply(ex, 409, r.error() + "\n"); return; }
        if (r.value() == null) { reply(ex, cmd.op() == Command.Op.GET ? 404 : 200, cmd.op() == Command.Op.GET ? "not found\n" : "OK\n"); return; }
        reply(ex, 200, r.value() + "\n");
    }

    private static void reply(HttpExchange ex, int code, String body) throws IOException {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.sendResponseHeaders(code, code == 204 ? -1 : b.length);
        if (code != 204) try (OutputStream os = ex.getResponseBody()) { os.write(b); }
        ex.close();
    }
}
