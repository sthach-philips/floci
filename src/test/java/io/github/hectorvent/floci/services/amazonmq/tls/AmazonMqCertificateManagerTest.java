package io.github.hectorvent.floci.services.amazonmq.tls;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.services.acm.CertificateGenerator;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Security;
import java.security.cert.X509Certificate;
import java.util.Collection;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.when;

class AmazonMqCertificateManagerTest {

    @TempDir
    Path tempDir;

    @BeforeAll
    static void registerBc() {
        if (Security.getProvider(BouncyCastleProvider.PROVIDER_NAME) == null) {
            Security.addProvider(new BouncyCastleProvider());
        }
    }

    private AmazonMqCertificateManager buildManager() {
        EmulatorConfig config = Mockito.mock(EmulatorConfig.class);
        var storage = Mockito.mock(EmulatorConfig.StorageConfig.class);
        when(config.storage()).thenReturn(storage);
        when(storage.hostPersistentPath()).thenReturn(tempDir.toAbsolutePath().toString());

        return new AmazonMqCertificateManager(new CertificateGenerator(), config);
    }

    private static Broker broker(String id) {
        Broker b = new Broker();
        b.setBrokerId(id);
        return b;
    }

    @Test
    void generateBrokerCertificateWritesPemFiles() throws Exception {
        var manager = buildManager();
        var cert = manager.generateBrokerCertificate(broker("b-abc"));

        assertNotNull(cert.certificatePem());
        assertTrue(cert.certificatePem().contains("BEGIN CERTIFICATE"));
        assertNotNull(cert.privateKeyPem());

        Path dir = manager.getCertDir("b-abc");
        assertTrue(Files.exists(dir.resolve("cert.pem")), "cert.pem must be written");
        assertTrue(Files.exists(dir.resolve("key.pem")), "key.pem must be written");
    }

    @Test
    void generatedCertIncludesNodeHostnamesAsSans() throws Exception {
        var manager = buildManager();
        var generated = manager.generateBrokerCertificate(broker("b-xyz"));

        CertificateGenerator gen = new CertificateGenerator();
        X509Certificate cert = gen.parseCertificate(generated.certificatePem());

        // SANs are in the subjectAlternativeNames extension; check node hostnames appear.
        Collection<List<?>> sans = cert.getSubjectAlternativeNames();
        assertNotNull(sans);
        var dnsNames = sans.stream()
                .filter(san -> san.get(0).equals(2)) // 2 = dNSName
                .map(san -> (String) san.get(1))
                .toList();

        assertTrue(dnsNames.contains("rabbit-b-xyz-1"), "SAN must include node 1");
        assertTrue(dnsNames.contains("rabbit-b-xyz-2"), "SAN must include node 2");
        assertTrue(dnsNames.contains("rabbit-b-xyz-3"), "SAN must include node 3");
        assertTrue(dnsNames.contains("haproxy-b-xyz"), "SAN must include haproxy hostname");
        assertTrue(dnsNames.contains("localhost"), "SAN must include localhost");
    }

    @Test
    void generateBrokerCertificateIsIdempotent() throws Exception {
        var manager = buildManager();
        var first = manager.generateBrokerCertificate(broker("b-idem"));
        var second = manager.generateBrokerCertificate(broker("b-idem"));

        // Second call reads from disk; cert PEM must be the same bytes.
        assertEquals(first.certificatePem(), second.certificatePem());
    }

    @Test
    void cleanupBrokerCertsDeletesDirWithStrayFiles() throws Exception {
        var manager = buildManager();
        manager.generateBrokerCertificate(broker("b-stray"));

        Path dir = manager.getCertDir("b-stray");
        Files.writeString(dir.resolve("stray.txt"), "unexpected");

        manager.cleanupBrokerCerts("b-stray");

        assertFalse(Files.exists(dir), "cert dir must be deleted even with stray files");
    }

    @Test
    void cleanupBrokerCertsDeletesFiles() throws Exception {
        var manager = buildManager();
        manager.generateBrokerCertificate(broker("b-del"));

        Path dir = manager.getCertDir("b-del");
        assertTrue(Files.exists(dir.resolve("cert.pem")));

        manager.cleanupBrokerCerts("b-del");

        assertFalse(Files.exists(dir.resolve("cert.pem")), "cert.pem must be deleted");
        assertFalse(Files.exists(dir.resolve("key.pem")), "key.pem must be deleted");
    }
}
