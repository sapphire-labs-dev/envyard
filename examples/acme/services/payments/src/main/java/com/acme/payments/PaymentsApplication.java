package com.acme.payments;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.util.UUID;

@SpringBootApplication
public class PaymentsApplication {
    public static void main(String[] args) {
        SpringApplication.run(PaymentsApplication.class, args);
    }

    @Bean
    NewTopic paymentProcessedTopic() {
        return TopicBuilder.name("payment-processed").partitions(1).replicas(1).build();
    }
}

@RestController
class PaymentsController {

    static final BigDecimal LIMIT = new BigDecimal("10000");

    record PaymentRequest(String orderRef, BigDecimal amount) {}
    record Payment(String id, String status) {}

    private final StringRedisTemplate redis;
    private final KafkaTemplate<String, String> kafka;

    PaymentsController(StringRedisTemplate redis, KafkaTemplate<String, String> kafka) {
        this.redis = redis;
        this.kafka = kafka;
    }

    @PostMapping("/payments")
    @ResponseStatus(HttpStatus.CREATED)
    Payment pay(@RequestBody PaymentRequest req) {
        String id = UUID.randomUUID().toString();
        String status = req.amount().compareTo(LIMIT) <= 0 ? "APPROVED" : "DECLINED";
        redis.opsForValue().set("payment:" + id, status);
        // consumed by notifications (outside most flows)
        kafka.send("payment-processed", id,
                "{\"paymentId\":\"%s\",\"orderRef\":\"%s\",\"amount\":%s,\"status\":\"%s\"}"
                        .formatted(id, req.orderRef(), req.amount().toPlainString(), status));
        return new Payment(id, status);
    }

    @GetMapping("/payments/{id}")
    Payment get(@PathVariable String id) {
        String status = redis.opsForValue().get("payment:" + id);
        if (status == null) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        return new Payment(id, status);
    }
}
