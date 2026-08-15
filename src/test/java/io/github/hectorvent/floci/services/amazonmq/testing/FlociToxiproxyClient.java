package io.github.hectorvent.floci.services.amazonmq.testing;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;

/**
 * Test utility for controlling Toxiproxy fault injection on Floci AmazonMQ cluster brokers.
 *
 * NOT part of Floci's public API -- lives in test scope only.
 * Tests hit Toxiproxy's native REST API directly; no custom Floci endpoints needed.
 *
 * Usage:
 *   var toxi = new FlociToxiproxyClient("http://localhost:" + adminPort);
 *   toxi.disableNode(2);           // HAProxy routes around node 2
 *   toxi.enableNode(2);            // restore node 2
 *   toxi.addLatency("edge-amqp", 500);  // 500ms on all connections
 *   toxi.reset();                  // remove all toxics
 */
public class FlociToxiproxyClient {

    private final String adminUrl;
    private final HttpClient http;

    // ponytail: proxy names match ToxiproxyManager.createToxiproxyProxy naming convention
    private static final String EDGE_PROXY = "edge-amqp";
    private static final List<String> NODE_PROXIES = List.of("node1-amqp", "node2-amqp", "node3-amqp");

    public FlociToxiproxyClient(String adminUrl) {
        this.adminUrl = adminUrl.endsWith("/") ? adminUrl.substring(0, adminUrl.length() - 1) : adminUrl;
        this.http = HttpClient.newHttpClient();
    }

    /**
     * Disable a specific node (1-indexed). Adds a timeout toxic with timeout=0
     * which immediately closes connections -- HAProxy health check will mark it down.
     */
    public void disableNode(int nodeIndex) {
        String proxy = nodeProxy(nodeIndex);
        addToxic(proxy, proxy + "_kill", "timeout", "downstream", "{\"timeout\":0}");
    }

    /**
     * Re-enable a previously disabled node by removing the kill toxic.
     */
    public void enableNode(int nodeIndex) {
        String proxy = nodeProxy(nodeIndex);
        removeToxic(proxy, proxy + "_kill");
    }

    /**
     * Add latency (ms) to all traffic through the edge proxy (client-facing).
     */
    public void addEdgeLatency(int latencyMs) {
        addLatency(EDGE_PROXY, latencyMs);
    }

    /**
     * Add latency (ms) to a specific node proxy.
     */
    public void addNodeLatency(int nodeIndex, int latencyMs) {
        addLatency(nodeProxy(nodeIndex), latencyMs);
    }

    /**
     * Add latency toxic to a named proxy.
     */
    public void addLatency(String proxyName, int latencyMs) {
        String attrs = "{\"latency\":" + latencyMs + ",\"jitter\":0}";
        addToxic(proxyName, proxyName + "_latency", "latency", "downstream", attrs);
    }

    /**
     * Simulate a bandwidth limit (bytes/sec) on a proxy.
     */
    public void addBandwidthLimit(String proxyName, int bytesPerSecond) {
        String attrs = "{\"rate\":" + bytesPerSecond + "}";
        addToxic(proxyName, proxyName + "_bandwidth", "bandwidth", "downstream", attrs);
    }

    /**
     * Simulate connection reset (slice_close toxic) after N bytes.
     */
    public void addSliceClose(String proxyName, int bytesBeforeClose) {
        String attrs = "{\"bytes_written\":" + bytesBeforeClose + "}";
        addToxic(proxyName, proxyName + "_slice", "slice_close", "downstream", attrs);
    }

    /**
     * Disable the edge proxy entirely -- simulates total NLB outage.
     */
    public void disableEdge() {
        addToxic(EDGE_PROXY, EDGE_PROXY + "_kill", "timeout", "downstream", "{\"timeout\":0}");
    }

    /**
     * Re-enable the edge proxy.
     */
    public void enableEdge() {
        removeToxic(EDGE_PROXY, EDGE_PROXY + "_kill");
    }

    /**
     * Remove all toxics from all proxies -- clean slate.
     */
    public void reset() {
        resetProxy(EDGE_PROXY);
        for (String proxy : NODE_PROXIES) {
            resetProxy(proxy);
        }
    }

    /**
     * Remove all toxics from a specific proxy by listing and deleting each.
     */
    public void resetProxy(String proxyName) {
        try {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(adminUrl + "/proxies/" + proxyName + "/toxics"))
                    .GET()
                    .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                return;
            }
            // ponytail: minimal JSON parse -- toxics response is [{"name":"..."},...]
            String body = resp.body();
            int idx = 0;
            while ((idx = body.indexOf("\"name\":\"", idx)) != -1) {
                idx += 8;
                int end = body.indexOf("\"", idx);
                if (end == -1) break;
                String toxicName = body.substring(idx, end);
                removeToxic(proxyName, toxicName);
                idx = end;
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to reset proxy " + proxyName, e);
        }
    }

    /**
     * Get the admin URL (useful for direct Toxiproxy API access beyond this utility).
     */
    public String getAdminUrl() {
        return adminUrl;
    }

    private void addToxic(String proxyName, String toxicName, String type, String stream, String attributes) {
        String body = "{\"name\":\"" + toxicName + "\",\"type\":\"" + type
                + "\",\"stream\":\"" + stream + "\",\"attributes\":" + attributes + "}";
        try {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(adminUrl + "/proxies/" + proxyName + "/toxics"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200 && resp.statusCode() != 201) {
                throw new RuntimeException("Add toxic " + toxicName + " on " + proxyName
                        + " failed (" + resp.statusCode() + "): " + resp.body());
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Add toxic " + toxicName + " on " + proxyName + " failed", e);
        }
    }

    private void removeToxic(String proxyName, String toxicName) {
        try {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(adminUrl + "/proxies/" + proxyName + "/toxics/" + toxicName))
                    .DELETE()
                    .build();
            HttpResponse<Void> resp = http.send(req, HttpResponse.BodyHandlers.discarding());
            if (resp.statusCode() != 204 && resp.statusCode() != 404) {
                throw new RuntimeException("Remove toxic " + toxicName + " from " + proxyName
                        + " failed (" + resp.statusCode() + ")");
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Remove toxic " + toxicName + " from " + proxyName + " failed", e);
        }
    }

    private static String nodeProxy(int nodeIndex) {
        if (nodeIndex < 1 || nodeIndex > NODE_PROXIES.size()) {
            throw new IllegalArgumentException("nodeIndex must be 1-" + NODE_PROXIES.size());
        }
        return NODE_PROXIES.get(nodeIndex - 1);
    }
}
