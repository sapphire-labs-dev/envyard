package com.acme.notifications;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@SpringBootApplication
public class NotificationsApplication {
    public static void main(String[] args) {
        SpringApplication.run(NotificationsApplication.class, args);
    }
}

@RestController
class NotificationsController {

    private final List<String> received = new CopyOnWriteArrayList<>();

    /** The "D" of the example: consumes what payments publishes, usually outside the flow. */
    @KafkaListener(topics = "payment-processed", groupId = "notifications")
    void onPaymentProcessed(String event) {
        System.out.println("notify customer: " + event);
        received.add(event);
    }

    @GetMapping("/notifications")
    List<String> list() {
        return received;
    }
}
