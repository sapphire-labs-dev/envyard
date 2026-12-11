package com.acme.gateway;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

import java.util.Map;

@SpringBootApplication
public class GatewayApplication {
    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }
}

@RestController
class CheckoutController {

    record CheckoutRequest(String sku, int quantity) {}

    private final RestClient orders;

    CheckoutController(@Value("${orders.base-url}") String ordersBaseUrl) {
        this.orders = RestClient.create(ordersBaseUrl);
    }

    /** Public entrypoint: forwards to orders; propagates orders' errors (e.g. 409 out of stock). */
    @PostMapping("/checkout")
    ResponseEntity<?> checkout(@RequestBody CheckoutRequest req) {
        try {
            @SuppressWarnings("unchecked")
            Map<String, Object> order = orders.post().uri("/orders").body(req).retrieve().body(Map.class);
            return ResponseEntity.ok(Map.of("via", "gateway", "order", order));
        } catch (RestClientResponseException e) {
            return ResponseEntity.status(e.getStatusCode())
                    .body(Map.of("via", "gateway", "error", e.getResponseBodyAsString()));
        }
    }
}
