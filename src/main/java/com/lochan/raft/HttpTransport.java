package com.lochan.raft;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

/** Real network transport: POSTs the binary-encoded message to http://peer/raft. Fire-and-forget. */
public class HttpTransport implements Transport {

    private final Map<Integer, String> addresses;     // id -> "host:port"
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(300))
            .executor(java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor())
            .build();

    public HttpTransport(Map<Integer, String> addresses) {
        this.addresses = addresses;
    }

    @Override
    public void send(int to, Message message) {
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://" + addresses.get(to) + "/raft"))
                .timeout(Duration.ofMillis(500))
                .POST(HttpRequest.BodyPublishers.ofByteArray(Codec.encode(message)))
                .build();
        http.sendAsync(req, HttpResponse.BodyHandlers.discarding());   // errors ignored: Raft retries
    }
}
