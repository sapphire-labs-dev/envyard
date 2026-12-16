package com.acme.alerts;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;

/** Reads the same topic as pricing, in a group of its own, and warns of what is expensive. */
@SpringBootApplication
public class AlertsApplication {

    private final ObjectMapper json = new ObjectMapper();
    private final KafkaTemplate<String, String> kafkaTemplate;

    AlertsApplication(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public static void main(String[] args) {
        SpringApplication.run(AlertsApplication.class, args);
    }

    @KafkaListener(topics = "product-changed")
    void onChange(String text) {
        try {
            JsonNode event = json.readTree(text);
            if (event.path("price").asDouble() > 1000) {
                kafkaTemplate.send("price-alert", event.path("sku").asText(),
                        json.createObjectNode().put("sku", event.path("sku").asText()).toString());
            }
        } catch (JsonProcessingException e) {
            System.out.println("not a message: " + e.getOriginalMessage());
        }
    }
}
