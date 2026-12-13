package com.acme.shipping;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;

/** shipping reads orders from RabbitMQ and asks, through SQS, for the labels of their parcels. */
@SpringBootApplication
public class ShippingApplication {
    private static final int ITEMS_PER_PARCEL = 3;

    record Order(String orderId, int items) {}

    record Labels(String orderId, int parcels) {}

    private final ObjectMapper json = new ObjectMapper();
    private final SqsClient sqs = SqsClient.create();

    public static void main(String[] args) {
        SpringApplication.run(ShippingApplication.class, args);
    }

    @Bean
    Jackson2JsonMessageConverter converter() {
        return new Jackson2JsonMessageConverter();
    }

    @RabbitListener(queues = "shipping-orders")
    void ship(@Payload Order order, @Header(AmqpHeaders.CORRELATION_ID) String correlationId) throws JsonProcessingException {
        if (order.items() == 0) {
            return;
        }
        String labels = json.writeValueAsString(new Labels(order.orderId(), Math.ceilDiv(order.items(), ITEMS_PER_PARCEL)));
        String queue = sqs.getQueueUrl(q -> q.queueName("labels")).queueUrl();
        sqs.sendMessage(m -> m.queueUrl(queue).messageBody(labels).messageAttributes(Map.of("correlationId",
                MessageAttributeValue.builder().dataType("String").stringValue(correlationId).build())));
    }
}
