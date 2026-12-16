/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.testing.benchmarks.dataflow;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Serializable;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;

/**
 * Deterministic mock RPC enrichment sidecar and client for B17 (10 ms) and S14 (15 ms).
 *
 * <p>Routes records deterministically by key hash modulo 100: 94% HIT, 5% NO_HIT, 1% ERROR/DLQ (or
 * configurable DLQ rate for S14: 2% DLQ). When {@code endpoint} is provided, invokes the co-located
 * HTTP mock sidecar; otherwise simulates identical deterministic blocking latency in-worker so
 * benchmarks run cleanly even without external sidecar VMs.
 */
@SuppressWarnings({"nullness"})
public final class MockRpcEnrichmentService {

  public enum Outcome {
    HIT,
    NO_HIT,
    ERROR
  }

  public static final class Client implements Serializable {
    private static final long serialVersionUID = 1L;
    private final String endpoint;
    private final long latencyMs;
    private final int dlqPercent;
    private final int noHitPercent;
    private transient HttpClient httpClient;

    public Client(String endpoint, long latencyMs, int dlqPercent, int noHitPercent) {
      this.endpoint = endpoint == null ? "" : endpoint.trim();
      this.latencyMs = Math.max(0L, latencyMs);
      this.dlqPercent = dlqPercent;
      this.noHitPercent = noHitPercent;
    }

    public List<Outcome> enrichBatch(List<String> keys) {
      if (!endpoint.isEmpty()) {
        callRemoteSidecar(keys.size());
      } else if (latencyMs > 0L) {
        try {
          Thread.sleep(latencyMs);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      List<Outcome> outcomes = new ArrayList<>(keys.size());
      for (String key : keys) {
        int bucket = (int) Math.floorMod(BenchmarkRecord.hashString(key), 100L);
        if (bucket < dlqPercent) {
          outcomes.add(Outcome.ERROR);
        } else if (bucket < dlqPercent + noHitPercent) {
          outcomes.add(Outcome.NO_HIT);
        } else {
          outcomes.add(Outcome.HIT);
        }
      }
      return outcomes;
    }

    private void callRemoteSidecar(int batchSize) {
      if (httpClient == null) {
        httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
      }
      try {
        HttpRequest req =
            HttpRequest.newBuilder()
                .uri(
                    URI.create(endpoint + "/enrich?latencyMs=" + latencyMs + "&batch=" + batchSize))
                .timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.ofString("{\"count\":" + batchSize + "}"))
                .header("Content-Type", "application/json")
                .build();
        httpClient.send(req, HttpResponse.BodyHandlers.discarding());
      } catch (Exception e) {
        // Fall back to deterministic sleep if sidecar is momentarily unreachable.
        if (latencyMs > 0L) {
          try {
            Thread.sleep(latencyMs);
          } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
          }
        }
      }
    }
  }

  /** Standalone HTTP mock sidecar entry point for co-located GCE / Cloud Run deployment. */
  public static void main(String[] args) throws IOException {
    int port = args.length > 0 ? Integer.parseInt(args[0]) : 8080;
    long defaultLatencyMs = args.length > 1 ? Long.parseLong(args[1]) : 10L;
    HttpServer server = HttpServer.create(new InetSocketAddress(port), 256);
    server.setExecutor(Executors.newFixedThreadPool(64));
    server.createContext(
        "/enrich",
        (HttpExchange exchange) -> {
          long delay = defaultLatencyMs;
          String query = exchange.getRequestURI().getQuery();
          if (query != null) {
            for (String part : query.split("&", -1)) {
              if (part.startsWith("latencyMs=")) {
                try {
                  delay = Long.parseLong(part.substring("latencyMs=".length()));
                } catch (NumberFormatException ignored) {
                  // keep default
                }
              }
            }
          }
          if (delay > 0) {
            try {
              Thread.sleep(delay);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
          byte[] resp = "{\"status\":\"ok\"}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, resp.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(resp);
          }
        });
    server.start();
    System.out.println("MockRpcEnrichmentService listening on port " + port);
  }
}
