package io.github.hectorvent.floci.services.amazonmq;

import io.quarkus.test.junit.QuarkusTestProfile;

import java.util.Map;

/**
 * Quarkus test profile that enables real Docker-backed AmazonMQ containers.
 * All other services keep their test-profile defaults (mock=true).
 */
public class DockerTestProfile implements QuarkusTestProfile {

    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of("floci.services.amazonmq.mock", "false");
    }
}
