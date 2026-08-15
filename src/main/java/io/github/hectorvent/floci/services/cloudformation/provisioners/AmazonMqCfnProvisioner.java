package io.github.hectorvent.floci.services.cloudformation.provisioners;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.hectorvent.floci.services.amazonmq.AmazonMqService;
import io.github.hectorvent.floci.services.amazonmq.CreateBrokerParams;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.model.MqUser;
import io.github.hectorvent.floci.services.cloudformation.model.StackResource;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * CloudFormation provisioning for Amazon MQ: {@code AWS::AmazonMQ::Broker}.
 */
@ApplicationScoped
public class AmazonMqCfnProvisioner implements CfnResourceProvisioner {

    private final AmazonMqService amazonMqService;

    @Inject
    public AmazonMqCfnProvisioner(AmazonMqService amazonMqService) {
        this.amazonMqService = amazonMqService;
    }

    @Override
    public Set<String> resourceTypes() {
        return Set.of("AWS::AmazonMQ::Broker");
    }

    @Override
    public void provision(StackResource r, JsonNode props, ProvisionContext ctx) {
        String brokerName = ctx.resolveOptional(props, "BrokerName");
        if (brokerName == null || brokerName.isBlank()) {
            brokerName = ctx.generatePhysicalName(r.getLogicalId(), 50, false);
        }

        String engineType = ctx.resolveOptional(props, "EngineType");
        String engineVersion = ctx.resolveOptional(props, "EngineVersion");
        String hostInstanceType = ctx.resolveOptional(props, "HostInstanceType");
        String deploymentMode = ctx.resolveOptional(props, "DeploymentMode");
        boolean publiclyAccessible = "true".equalsIgnoreCase(ctx.resolveOptional(props, "PubliclyAccessible"));
        boolean autoMinorVersionUpgrade = "true".equalsIgnoreCase(ctx.resolveOptional(props, "AutoMinorVersionUpgrade"));

        List<MqUser> users = new ArrayList<>();
        if (props != null && props.has("Users") && props.get("Users").isArray()) {
            for (JsonNode userNode : props.get("Users")) {
                String username = userNode.has("Username") ? ctx.engine().resolve(userNode.get("Username")) : null;
                String password = userNode.has("Password") ? ctx.engine().resolve(userNode.get("Password")) : null;
                List<String> groups = new ArrayList<>();
                if (userNode.has("Groups") && userNode.get("Groups").isArray()) {
                    for (JsonNode g : userNode.get("Groups")) {
                        groups.add(ctx.engine().resolve(g));
                    }
                }
                users.add(new MqUser(username, password, false, groups));
            }
        }

        Map<String, String> tags = new HashMap<>();
        if (props != null && props.has("Tags") && props.get("Tags").isArray()) {
            for (JsonNode tagNode : props.get("Tags")) {
                String key = tagNode.has("Key") ? ctx.engine().resolve(tagNode.get("Key")) : null;
                String value = tagNode.has("Value") ? ctx.engine().resolve(tagNode.get("Value")) : null;
                if (key != null) {
                    tags.put(key, value);
                }
            }
        }

        CreateBrokerParams params = new CreateBrokerParams(
                brokerName, engineType, engineVersion, deploymentMode,
                hostInstanceType, publiclyAccessible, autoMinorVersionUpgrade, users, tags, null);

        Broker broker = amazonMqService.createBroker(params);

        r.setPhysicalId(broker.getBrokerId());
        r.getAttributes().put("Arn", broker.getBrokerArn());
        r.getAttributes().put("BrokerId", broker.getBrokerId());

        List<String> amqpEndpoints = broker.getBrokerInstances().stream()
                .flatMap(instance -> instance.getEndpoints() != null
                        ? instance.getEndpoints().stream() : java.util.stream.Stream.empty())
                .collect(Collectors.toList());
        r.getAttributes().put("AmqpEndpoints", String.join(",", amqpEndpoints));

        // ConfigurationId is not yet tracked in the Broker model; emit empty to satisfy GetAtt.
        // ponytail: replace with broker.getConfigurationId() when the field is added
        r.getAttributes().put("ConfigurationId", "");
    }

    @Override
    public void delete(String resourceType, String physicalId, String region) {
        amazonMqService.deleteBroker(physicalId);
    }
}
