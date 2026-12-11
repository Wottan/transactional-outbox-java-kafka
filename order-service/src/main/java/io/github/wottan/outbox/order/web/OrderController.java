package io.github.wottan.outbox.order.web;

import io.github.wottan.outbox.order.Order;
import io.github.wottan.outbox.order.OrderService;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/orders")
final class OrderController {

    private static final int MAX_BODY_BYTES = 16 * 1024;
    private static final String CORRELATION = "X-Correlation-Id";
    private static final Pattern JSON_UTF8 = Pattern.compile(
            "application/json(?:\\s*;\\s*charset\\s*=\\s*(?:UTF-8|\"UTF-8\"))?", Pattern.CASE_INSENSITIVE);

    private final OrderService service;

    OrderController(OrderService service) {
        this.service = service;
    }

    @PostMapping
    ResponseEntity<?> create(HttpServletRequest request) {
        if (Collections.list(request.getHeaders("Content-Type")).size() != 1
                || request.getContentType() == null || !JSON_UTF8.matcher(request.getContentType().strip()).matches()) {
            return problem(415, "Unsupported media type", "UNSUPPORTED_MEDIA_TYPE");
        }
        if (request.getContentLengthLong() > MAX_BODY_BYTES) {
            return tooLarge();
        }
        byte[] body;
        try {
            body = request.getInputStream().readNBytes(MAX_BODY_BYTES + 1);
        } catch (IOException failure) {
            return invalid();
        }
        if (body.length > MAX_BODY_BYTES) {
            return tooLarge();
        }
        List<Order.Item> items;
        UUID correlationId;
        try {
            String text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(body)).toString();
            items = OrderRequest.items(text);
            List<String> correlations = Collections.list(request.getHeaders(CORRELATION));
            if (correlations.size() > 1) {
                return invalid();
            }
            correlationId = correlations.isEmpty() ? UUID.randomUUID() : OrderRequest.uuid(correlations.getFirst());
        } catch (IllegalArgumentException | IOException failure) {
            return invalid();
        }
        Order order = service.create(items, correlationId);
        return ResponseEntity.created(URI.create("/api/v1/orders/" + order.orderId()))
                .header(CORRELATION, order.correlationId().toString()).body(order);
    }

    @GetMapping("/{orderId}")
    ResponseEntity<?> get(@PathVariable("orderId") String orderId) {
        UUID id;
        try {
            id = OrderRequest.uuid(orderId);
        } catch (IllegalArgumentException failure) {
            return invalid();
        }
        var order = service.find(id);
        if (order.isEmpty()) {
            return problem(404, "Order not found", "ORDER_NOT_FOUND");
        }
        return ResponseEntity.ok().header(CORRELATION, order.get().correlationId().toString()).body(order.get());
    }

    @ExceptionHandler(OrderService.PersistenceFailure.class)
    ResponseEntity<Problem> persistenceFailure(OrderService.PersistenceFailure failure) {
        ResponseEntity<Problem> response = switch (failure.reason()) {
            case UNAVAILABLE -> problem(503, "Orders unavailable", "ORDERS_UNAVAILABLE");
            case COMMIT_UNKNOWN -> problem(503, "Order commit outcome unknown", "ORDER_COMMIT_UNKNOWN");
            case WRITE_FAILED -> problem(500, "Order persistence failed", "ORDER_PERSISTENCE_FAILED");
            case READ_FAILED -> problem(500, "Order read failed", "ORDER_READ_FAILED");
        };
        if (failure.correlationId() == null) {
            return response;
        }
        return ResponseEntity.status(response.getStatusCode()).headers(response.getHeaders())
                .header(CORRELATION, failure.correlationId().toString()).body(response.getBody());
    }

    private static ResponseEntity<Problem> invalid() {
        return problem(400, "Invalid request", "INVALID_REQUEST");
    }

    private static ResponseEntity<Problem> tooLarge() {
        return problem(413, "Request too large", "REQUEST_TOO_LARGE");
    }

    private static ResponseEntity<Problem> problem(int status, String title, String code) {
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(new Problem("about:blank", title, status, code));
    }

    record Problem(String type, String title, int status, String code) {}
}
