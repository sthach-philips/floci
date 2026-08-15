package io.github.hectorvent.floci.services.amazonmq;

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.EndpointInfo;
import io.github.hectorvent.floci.services.amazonmq.container.ToxiproxyManager;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.testing.FlociToxiproxyClient;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.*;

import java.util.concurrent.TimeUnit;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Docker-backed integration tests for the CLUSTER_MULTI_AZ deployment mode.
 * Spins up 5 real containers (3 RabbitMQ + 1 HAProxy + 1 Toxiproxy) and exercises
 * the full cluster lifecycle via the REST API.
 *
 * All tests are skipped when Docker is unavailable (CI without Docker daemon).
 * Tests share a single broker to amortize the 5-container spin-up cost.
 */
@QuarkusTest
@TestProfile(DockerTestProfile.class)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class AmazonMqClusterDockerIT {

    private static final String ADMIN_USER = "admin";
    private static final String ADMIN_PASS = "AdminPass123";

    // ponytail: static field shared across @Order methods; set in test 1, read by 2-5
    private static String brokerId;

    @Inject
    AmazonMqService amazonMqService;

    @Inject
    ToxiproxyManager toxiproxyManager;

    @BeforeAll
    static void requireDocker() {
        assumeTrue(isDockerAvailable(), "Docker not available -- skipping Docker integration tests");
    }

    @AfterAll
    static void cleanup() {
        if (brokerId != null) {
            try {
                given().when().delete("/v1/brokers/{id}", brokerId).then().statusCode(200);
            } catch (Exception ignored) {
                // best-effort cleanup
            }
        }
    }

    static boolean isDockerAvailable() {
        try {
            Process p = new ProcessBuilder("docker", "info")
                    .redirectErrorStream(true)
                    .start();
            return p.waitFor() == 0;
        } catch (Exception e) {
            return false;
        }
    }

    @Test
    @Order(1)
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    void createClusterBrokerReachesRunning() {
        // startCluster blocks until all 3 nodes form the cluster + HAProxy + Toxiproxy start.
        // The POST returns only after broker state is RUNNING.
        brokerId = given()
            .contentType("application/json")
            .body("""
                {"brokerName": "docker-it-cluster", "engineType": "RABBITMQ",
                 "deploymentMode": "CLUSTER_MULTI_AZ", "hostInstanceType": "mq.m5.large",
                 "publiclyAccessible": false,
                 "users": [{"username": "admin", "password": "AdminPass123", "consoleAccess": true}]}
                """)
        .when()
            .post("/v1/brokers")
        .then()
            .statusCode(200)
            .body("brokerState", equalTo("RUNNING"))
            .body("deploymentMode", equalTo("CLUSTER_MULTI_AZ"))
            .extract().path("brokerId");
    }

    @Test
    @Order(2)
    void describeClusterHasThreeInstancesWithAmqpEndpoints() {
        given()
        .when()
            .get("/v1/brokers/{id}", brokerId)
        .then()
            .statusCode(200)
            .body("brokerState", equalTo("RUNNING"))
            // cluster exposes 3 node instances, each with its own AMQP endpoint
            .body("brokerInstances[0].endpoints[0]", startsWith("amqp://"))
            .body("brokerInstances[1].endpoints[0]", startsWith("amqp://"))
            .body("brokerInstances[2].endpoints[0]", startsWith("amqp://"));
    }

    @Test
    @Order(3)
    void amqpClientConnectsToNodeEndpoint() throws Exception {
        String endpoint = given()
            .when()
                .get("/v1/brokers/{id}", brokerId)
            .then()
                .statusCode(200)
                .extract().path("brokerInstances[0].endpoints[0]");

        // endpoint format: amqp://HOST:PORT
        java.net.URI uri = java.net.URI.create(endpoint);
        ConnectionFactory cf = new ConnectionFactory();
        cf.setHost(uri.getHost());
        cf.setPort(uri.getPort());
        cf.setUsername(ADMIN_USER);
        cf.setPassword(ADMIN_PASS);
        cf.setVirtualHost("/");
        cf.setConnectionTimeout(15_000);
        try (Connection conn = cf.newConnection()) {
            assertTrue(conn.isOpen(), "AMQP connection to node 1 should be open");
        }
    }

    @Test
    @Order(4)
    @Timeout(value = 4, unit = TimeUnit.MINUTES)
    void rollingRestartReturnsToRunning() {
        given()
            .contentType("application/json")
        .when()
            .post("/v1/brokers/{id}/reboot", brokerId)
        .then()
            .statusCode(200);

        // Rolling restart is async; poll until RUNNING (each node is cycled sequentially)
        Awaitility.await("broker returns RUNNING after rolling restart")
            .atMost(3, TimeUnit.MINUTES)
            .pollInterval(5, TimeUnit.SECONDS)
            .until(() -> "RUNNING".equals(
                given().when().get("/v1/brokers/{id}", brokerId)
                    .then().statusCode(200).extract().<String>path("brokerState")));
    }

    @Test
    @Order(5)
    void toxiproxyFaultInjectionDoesNotBreakBrokerOps() {
        // Inject 300ms latency on the edge proxy, verify describe still works, then clean up.
        Broker broker = amazonMqService.describeBroker(brokerId);
        EndpointInfo admin = toxiproxyManager.getAdminEndpoint(broker);
        var toxi = new FlociToxiproxyClient("http://" + admin.host() + ":" + admin.port());

        toxi.addEdgeLatency(300);
        try {
            given()
            .when()
                .get("/v1/brokers/{id}", brokerId)
            .then()
                .statusCode(200)
                .body("brokerState", equalTo("RUNNING"));
        } finally {
            toxi.reset();
        }
    }
}
