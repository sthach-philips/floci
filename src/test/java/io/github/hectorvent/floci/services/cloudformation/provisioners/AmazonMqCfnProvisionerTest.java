package io.github.hectorvent.floci.services.cloudformation.provisioners;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.hectorvent.floci.services.amazonmq.AmazonMqService;
import io.github.hectorvent.floci.services.amazonmq.CreateBrokerParams;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerInstance;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerState;
import io.github.hectorvent.floci.services.cloudformation.CloudFormationTemplateEngine;
import io.github.hectorvent.floci.services.cloudformation.model.StackResource;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.HashMap;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AmazonMqCfnProvisionerTest {

    private final AmazonMqService amazonMqService = mock(AmazonMqService.class);
    private final AmazonMqCfnProvisioner provisioner = new AmazonMqCfnProvisioner(amazonMqService);
    private final ObjectMapper mapper = new ObjectMapper();

    private ProvisionContext ctx() {
        CloudFormationTemplateEngine engine = mock(CloudFormationTemplateEngine.class);
        when(engine.resolve(any())).thenAnswer(inv -> {
            JsonNode node = inv.getArgument(0);
            return node == null ? null : node.asText();
        });
        return new ProvisionContext(engine, "us-east-1", "000000000000", "test-stack");
    }

    private StackResource resource(String logicalId) {
        StackResource r = new StackResource();
        r.setLogicalId(logicalId);
        r.setResourceType("AWS::AmazonMQ::Broker");
        r.setAttributes(new HashMap<>());
        return r;
    }

    private Broker stubBroker(String brokerId, String brokerName, String arn, String deploymentMode) {
        Broker broker = new Broker(brokerId, arn, brokerName, "RABBITMQ",
                "3.13", deploymentMode, "mq.m5.large");
        broker.setBrokerState(BrokerState.RUNNING);
        broker.setConfigurationId("c-test-config-id");
        broker.setBrokerInstances(List.of(
                new BrokerInstance("http://localhost:15672",
                        List.of("amqp://localhost:5672"), "localhost")));
        return broker;
    }

    @Test
    void provisionCreatesBrokerAndSetsAttributes() {
        String brokerId = "b-abc123";
        String brokerArn = "arn:aws:mq:us-east-1:000000000000:broker:my-broker:" + brokerId;
        when(amazonMqService.createBroker(any(CreateBrokerParams.class)))
                .thenReturn(stubBroker(brokerId, "my-broker", brokerArn, "CLUSTER_MULTI_AZ"));

        ObjectNode props = mapper.createObjectNode()
                .put("BrokerName", "my-broker")
                .put("EngineType", "RABBITMQ")
                .put("EngineVersion", "3.13")
                .put("DeploymentMode", "CLUSTER_MULTI_AZ")
                .put("HostInstanceType", "mq.m5.large")
                .put("PubliclyAccessible", "false");
        ObjectNode userNode = mapper.createObjectNode()
                .put("Username", "admin")
                .put("Password", "AdminPass123");
        ArrayNode users = mapper.createArrayNode();
        users.add(userNode);
        props.set("Users", users);

        StackResource r = resource("MyBroker");
        provisioner.provision(r, props, ctx());

        assertEquals(brokerId, r.getPhysicalId());
        assertEquals(brokerArn, r.getAttributes().get("Arn"));
        assertEquals(brokerId, r.getAttributes().get("BrokerId"));
        assertNotNull(r.getAttributes().get("AmqpEndpoints"));
        // endpoint list contains the mock amqp endpoint
        assertEquals("amqp://localhost:5672", r.getAttributes().get("AmqpEndpoints"));
        assertTrue(r.getAttributes().get("ConfigurationId").startsWith("c-"));

        ArgumentCaptor<CreateBrokerParams> captor = ArgumentCaptor.forClass(CreateBrokerParams.class);
        verify(amazonMqService).createBroker(captor.capture());
        CreateBrokerParams captured = captor.getValue();
        assertEquals("my-broker", captured.brokerName());
        assertEquals("RABBITMQ", captured.engineType());
        assertEquals("CLUSTER_MULTI_AZ", captured.deploymentMode());
        assertEquals(1, captured.users().size());
        assertEquals("admin", captured.users().get(0).getUsername());
    }

    @Test
    void deleteCallsDeleteBroker() {
        provisioner.delete("AWS::AmazonMQ::Broker", "b-xyz999", "us-east-1");
        verify(amazonMqService).deleteBroker("b-xyz999");
    }

    @Test
    void provisionCluster_amqpEndpointsIncludesAllNodes() {
        String brokerId = "b-cluster123";
        String brokerArn = "arn:aws:mq:us-east-1:000000000000:broker:my-cluster:" + brokerId;

        Broker broker = new Broker(brokerId, brokerArn, "my-cluster", "RABBITMQ",
                "3.13", "CLUSTER_MULTI_AZ", "mq.m5.large");
        broker.setBrokerState(BrokerState.RUNNING);
        broker.setConfigurationId("c-cluster-config");
        broker.setBrokerInstances(List.of(
                new BrokerInstance("http://node1:15672", List.of("amqp://node1:5672"), "node1"),
                new BrokerInstance("http://node2:15672", List.of("amqp://node2:5672"), "node2"),
                new BrokerInstance("http://node3:15672", List.of("amqp://node3:5672"), "node3")));
        when(amazonMqService.createBroker(any(CreateBrokerParams.class))).thenReturn(broker);

        ObjectNode props = mapper.createObjectNode()
                .put("BrokerName", "my-cluster")
                .put("EngineType", "RABBITMQ")
                .put("EngineVersion", "3.13")
                .put("DeploymentMode", "CLUSTER_MULTI_AZ")
                .put("HostInstanceType", "mq.m5.large")
                .put("PubliclyAccessible", "false");
        props.set("Users", mapper.createArrayNode()
                .add(mapper.createObjectNode().put("Username", "admin").put("Password", "pass")));

        StackResource r = resource("MyCluster");
        provisioner.provision(r, props, ctx());

        assertEquals("amqp://node1:5672,amqp://node2:5672,amqp://node3:5672",
                r.getAttributes().get("AmqpEndpoints"));
    }
}
