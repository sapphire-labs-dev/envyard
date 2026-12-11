package com.acme.orders;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.List;
import java.util.Map;

@SpringBootApplication
public class OrdersApplication {
    public static void main(String[] args) {
        SpringApplication.run(OrdersApplication.class, args);
    }

    @Bean
    NewTopic orderCreatedTopic() {
        return TopicBuilder.name("order-created").partitions(1).replicas(1).build();
    }
}

@RestController
class OrdersController {

    record CreateOrder(String sku, int quantity) {}
    record Stock(String sku, int available, BigDecimal unitPrice) {}
    record Payment(String id, String status) {}
    record Order(long id, String sku, int quantity, BigDecimal amount, String paymentId, String status) {}

    private final JdbcTemplate db;
    private final KafkaTemplate<String, String> kafka;
    private final RestClient payments;
    private final RestClient inventory;

    OrdersController(JdbcTemplate db, KafkaTemplate<String, String> kafka,
                     @Value("${payments.base-url}") String paymentsUrl,
                     @Value("${inventory.base-url}") String inventoryUrl) {
        this.db = db;
        this.kafka = kafka;
        this.payments = RestClient.create(paymentsUrl);
        this.inventory = RestClient.create(inventoryUrl);
    }

    @PostMapping("/orders")
    Order create(@RequestBody CreateOrder req) {
        Stock stock = inventory.get().uri("/inventory/{sku}", req.sku()).retrieve().body(Stock.class);
        if (stock == null || stock.available() < req.quantity()) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "not enough stock for " + req.sku());
        }
        BigDecimal amount = stock.unitPrice().multiply(BigDecimal.valueOf(req.quantity()));
        Payment payment = payments.post().uri("/payments")
                .body(Map.of("orderRef", req.sku(), "amount", amount))
                .retrieve().body(Payment.class);
        String status = payment != null && "APPROVED".equals(payment.status()) ? "CONFIRMED" : "REJECTED";

        var keys = new GeneratedKeyHolder();
        db.update(con -> {
            PreparedStatement ps = con.prepareStatement(
                    "INSERT INTO orders (sku, quantity, amount, payment_id, status) VALUES (?,?,?,?,?)",
                    Statement.RETURN_GENERATED_KEYS);
            ps.setString(1, req.sku());
            ps.setInt(2, req.quantity());
            ps.setBigDecimal(3, amount);
            ps.setString(4, payment == null ? null : payment.id());
            ps.setString(5, status);
            return ps;
        }, keys);
        long id = ((Number) keys.getKeys().get("id")).longValue();

        Order order = new Order(id, req.sku(), req.quantity(), amount, payment == null ? null : payment.id(), status);
        kafka.send("order-created", String.valueOf(id),
                "{\"id\":%d,\"sku\":\"%s\",\"status\":\"%s\"}".formatted(id, req.sku(), status));
        return order;
    }

    @GetMapping("/orders")
    List<Order> list() {
        return db.query("SELECT * FROM orders ORDER BY id", (rs, i) -> new Order(rs.getLong("id"),
                rs.getString("sku"), rs.getInt("quantity"), rs.getBigDecimal("amount"),
                rs.getString("payment_id"), rs.getString("status")));
    }

    @GetMapping("/orders/{id}")
    Order get(@PathVariable long id) {
        return list().stream().filter(o -> o.id() == id).findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }
}
