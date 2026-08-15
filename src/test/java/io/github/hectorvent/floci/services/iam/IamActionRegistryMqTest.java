package io.github.hectorvent.floci.services.iam;

import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedHashMap;
import jakarta.ws.rs.core.UriInfo;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.when;

class IamActionRegistryMqTest {

    private final IamActionRegistry registry = new IamActionRegistry();

    @Test
    void createBroker() {
        assertEquals("mq:CreateBroker", registry.resolve("mq", ctx("POST", "/v1/brokers")));
    }

    @Test
    void listBrokers() {
        assertEquals("mq:ListBrokers", registry.resolve("mq", ctx("GET", "/v1/brokers")));
    }

    @Test
    void describeBroker() {
        assertEquals("mq:DescribeBroker", registry.resolve("mq", ctx("GET", "/v1/brokers/broker-id-123")));
    }

    @Test
    void deleteBroker() {
        assertEquals("mq:DeleteBroker", registry.resolve("mq", ctx("DELETE", "/v1/brokers/broker-id-123")));
    }

    @Test
    void rebootBroker() {
        assertEquals("mq:RebootBroker", registry.resolve("mq", ctx("POST", "/v1/brokers/broker-id-123/reboot")));
    }

    @Test
    void updateBroker() {
        assertEquals("mq:UpdateBroker", registry.resolve("mq", ctx("PUT", "/v1/brokers/broker-id-123")));
    }

    @Test
    void createUser() {
        assertEquals("mq:CreateUser", registry.resolve("mq", ctx("POST", "/v1/brokers/broker-id-123/users")));
    }

    @Test
    void listUsers() {
        assertEquals("mq:ListUsers", registry.resolve("mq", ctx("GET", "/v1/brokers/broker-id-123/users")));
    }

    @Test
    void describeUser() {
        assertEquals("mq:DescribeUser", registry.resolve("mq", ctx("GET", "/v1/brokers/broker-id-123/users/admin")));
    }

    @Test
    void deleteUser() {
        assertEquals("mq:DeleteUser", registry.resolve("mq", ctx("DELETE", "/v1/brokers/broker-id-123/users/admin")));
    }

    private static ContainerRequestContext ctx(String method, String path) {
        ContainerRequestContext ctx = Mockito.mock(ContainerRequestContext.class);
        UriInfo uriInfo = Mockito.mock(UriInfo.class);
        when(uriInfo.getQueryParameters()).thenReturn(new MultivaluedHashMap<>());
        when(uriInfo.getPath()).thenReturn(path);
        when(ctx.getUriInfo()).thenReturn(uriInfo);
        when(ctx.getMediaType()).thenReturn(MediaType.APPLICATION_JSON_TYPE);
        when(ctx.getMethod()).thenReturn(method);
        when(ctx.getEntityStream()).thenReturn(new ByteArrayInputStream(new byte[0]));
        return ctx;
    }
}
