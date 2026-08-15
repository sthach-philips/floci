package io.github.hectorvent.floci.services.amazonmq.tls;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.services.acm.CertificateGenerator;
import io.github.hectorvent.floci.services.acm.CertificateGenerator.GeneratedCertificate;
import io.github.hectorvent.floci.services.acm.model.KeyAlgorithm;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * Generates and persists self-signed TLS certificates for AmazonMQ cluster broker nodes.
 * Each broker gets its own cert covering all node hostnames; the same cert acts as the
 * trust anchor clients must add to their CA store (ponytail: no CA hierarchy needed for
 * a test emulator -- the broker cert IS the trust anchor).
 */
@ApplicationScoped
public class AmazonMqCertificateManager {

    private static final Logger LOG = Logger.getLogger(AmazonMqCertificateManager.class);

    static final String CERT_FILE = "cert.pem";
    static final String KEY_FILE = "key.pem";

    private final CertificateGenerator certificateGenerator;
    private final EmulatorConfig config;

    @Inject
    public AmazonMqCertificateManager(CertificateGenerator certificateGenerator, EmulatorConfig config) {
        this.certificateGenerator = certificateGenerator;
        this.config = config;
    }

    /**
     * Generates a self-signed cert for the broker, writes cert.pem + key.pem to
     * {@code {persistentPath}/amazonmq/{brokerId}/tls/}, and returns the cert.
     * Idempotent: if the files already exist, returns the existing cert.
     */
    public GeneratedCertificate generateBrokerCertificate(Broker broker) {
        String brokerId = broker.getBrokerId();
        Path dir = getCertDir(brokerId);
        Path certPath = dir.resolve(CERT_FILE);
        Path keyPath = dir.resolve(KEY_FILE);

        // Reuse persisted cert across restarts.
        if (Files.exists(certPath) && Files.exists(keyPath)) {
            try {
                String existingCert = Files.readString(certPath);
                String existingKey = Files.readString(keyPath);
                LOG.debugv("Reusing existing TLS cert for broker {0}", brokerId);
                // Return a minimal GeneratedCertificate with just the PEM fields populated.
                return new GeneratedCertificate(existingCert, existingKey, null, null, null, null, null, null);
            } catch (IOException e) {
                LOG.warnv("Failed to read existing cert for broker {0}, regenerating: {1}", brokerId, e.getMessage());
            }
        }

        String primaryHostname = "rabbit-" + brokerId + "-1";
        List<String> sans = List.of(
                "rabbit-" + brokerId + "-1",
                "rabbit-" + brokerId + "-2",
                "rabbit-" + brokerId + "-3",
                "haproxy-" + brokerId,
                "*.floci-mq-" + brokerId,
                "localhost"
        );

        GeneratedCertificate cert = certificateGenerator.generateSelfSignedCertificate(
                primaryHostname, sans, KeyAlgorithm.EC_prime256v1);

        writeCertFiles(brokerId, cert);
        LOG.infov("Generated TLS cert for broker {0} at {1}", brokerId, dir);
        return cert;
    }

    /**
     * Writes cert.pem and key.pem to the broker's TLS directory.
     */
    public void writeCertFiles(String brokerId, GeneratedCertificate cert) {
        Path dir = getCertDir(brokerId);
        try {
            Files.createDirectories(dir);
            Files.writeString(dir.resolve(CERT_FILE), cert.certificatePem());
            Files.writeString(dir.resolve(KEY_FILE), cert.privateKeyPem());
        } catch (IOException e) {
            throw new RuntimeException("Failed to write TLS cert files for broker " + brokerId, e);
        }
    }

    /**
     * Returns the host path to the TLS cert directory for bind-mounting into containers.
     * Path: {@code {hostPersistentPath}/amazonmq/{brokerId}/tls}
     */
    public Path getCertDir(String brokerId) {
        return Path.of(config.storage().hostPersistentPath())
                .resolve("amazonmq")
                .resolve(brokerId)
                .resolve("tls");
    }

    /**
     * Deletes the broker's TLS cert directory on broker deletion.
     */
    public void cleanupBrokerCerts(String brokerId) {
        Path dir = getCertDir(brokerId);
        try {
            if (Files.exists(dir)) {
                Files.deleteIfExists(dir.resolve(CERT_FILE));
                Files.deleteIfExists(dir.resolve(KEY_FILE));
                // Delete any stray files so the directory delete doesn't silently no-op.
                try (var remaining = Files.list(dir)) {
                    remaining.forEach(f -> {
                        try { Files.deleteIfExists(f); } catch (IOException ignored) {
                            LOG.debugv("Could not delete stray file {0}", f);
                        }
                    });
                }
                Files.deleteIfExists(dir);
                LOG.debugv("Deleted TLS cert dir for broker {0}", brokerId);
            }
        } catch (IOException e) {
            LOG.warnv("Failed to clean up TLS certs for broker {0}: {1}", brokerId, e.getMessage());
        }
    }
}
