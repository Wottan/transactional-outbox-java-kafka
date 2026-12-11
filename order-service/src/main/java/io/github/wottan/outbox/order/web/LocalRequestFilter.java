package io.github.wottan.outbox.order.web;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
final class LocalRequestFilter extends OncePerRequestFilter {

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        List<String> hosts = Collections.list(request.getHeaders("Host"));
        String allowedHost = "127.0.0.1:" + request.getLocalPort();
        if (request.getHeader("Origin") != null || !hosts.equals(List.of(allowedHost))) {
            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
            String path = request.getRequestURI();
            if (path.equals("/api/v1/orders") || path.startsWith("/api/v1/orders/")) {
                response.setContentType("application/problem+json");
                response.getWriter().write("""
                        {"type":"about:blank","title":"Untrusted request","status":403,"code":"UNTRUSTED_REQUEST"}
                        """);
            }
            return;
        }
        chain.doFilter(request, response);
    }
}
