package io.github.wottan.outbox.inventory.web;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class LocalRequestFilterTest {

    private final LocalRequestFilter filter = new LocalRequestFilter();

    @Test
    void allowsTheExactLoopbackAuthorityOnTheBoundPort() throws Exception {
        MockHttpServletRequest request = request("127.0.0.1:48123");
        assertTrue(runFilter(request, new MockHttpServletResponse()));
    }

    @Test
    void rejectsOriginEvenWhenTheHostIsAllowed() throws Exception {
        MockHttpServletRequest request = request("127.0.0.1:48123");
        request.addHeader("Origin", "null");
        assertForbidden(request);
    }

    @Test
    void rejectsAnUntrustedHostDespiteForwardedHeaders() throws Exception {
        MockHttpServletRequest request = request("lab.invalid:48123");
        request.addHeader("X-Forwarded-Host", "127.0.0.1:48123");
        assertForbidden(request);
    }

    @Test
    void rejectsMissingOrAmbiguousHost() throws Exception {
        assertForbidden(request());
        assertForbidden(request("127.0.0.1:48123", "127.0.0.1:48123"));
    }

    private static MockHttpServletRequest request(String... hosts) {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/actuator/health");
        request.setLocalPort(48123);
        for (String host : hosts) {
            request.addHeader("Host", host);
        }
        return request;
    }

    private void assertForbidden(MockHttpServletRequest request) throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();
        assertFalse(runFilter(request, response));
        assertEquals(403, response.getStatus());
        assertEquals("", response.getContentAsString());
    }

    private boolean runFilter(MockHttpServletRequest request, MockHttpServletResponse response)
            throws Exception {
        AtomicBoolean called = new AtomicBoolean();
        filter.doFilter(request, response, (req, res) -> called.set(true));
        return called.get();
    }
}
