package com.acme.pricing;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.CodedInputStream;
import org.apache.kafka.streams.StreamsBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

import java.io.IOException;
import java.util.Map;

@SpringBootApplication
@EnableKafkaStreams
public class PricingApplication {
    public static void main(String[] args) {
        SpringApplication.run(PricingApplication.class, args);
    }
}

/** Keeps the last price of each product in Redis, and prices the orders with them. It is Kafka Streams. */
@Component
class Prices {

    private static final String ORDERS = "order-placed";

    private final ObjectMapper json = new ObjectMapper();
    private final StringRedisTemplate redis;

    Prices(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Autowired
    void topology(StreamsBuilder builder) {
        builder.<String, String>stream("product-changed").foreach((key, value) -> keep(value));
        builder.<String, String>stream(ORDERS).mapValues(this::price).filter((key, value) -> value != null).to("order-priced");
    }

    private void keep(String text) {
        JsonNode event = read(text);
        if (event == null || !"PRICE".equals(event.path("type").asText())) {
            return;
        }
        String sku = event.path("sku").asText();
        redis.opsForValue().set("price:" + sku, event.path("price").asText());
        if (event.hasNonNull("description")) {
            redis.opsForValue().set("description:" + sku, event.path("description").asText());
        }
    }

    private String price(String text) {
        JsonNode order = read(text);
        if (order == null) {
            return null;
        }
        ObjectNode out = json.createObjectNode().put("orderId", order.path("orderId").asText());
        ObjectNode prices = out.putObject("prices");
        ObjectNode descriptions = out.putObject("descriptions");
        for (JsonNode sku : order.path("skus")) {
            String price = redis.opsForValue().get("price:" + sku.asText());
            String description = redis.opsForValue().get("description:" + sku.asText());
            if (price != null) {
                prices.put(sku.asText(), Double.parseDouble(price));
            }
            if (description != null) {
                descriptions.put(sku.asText(), description);
            }
        }
        return out.toString();
    }

    /** A message that is not JSON is left out: it does not stop those that come after it. */
    private JsonNode read(String text) {
        try {
            JsonNode node = json.readTree(text);
            return node != null && node.isObject() ? node : null;
        } catch (IOException e) {
            System.out.println("not a message: " + e.getMessage());
            return null;
        }
    }
}

@RestController
class Quotes {

    private final StringRedisTemplate redis;
    private final RestClient supplier;

    Quotes(StringRedisTemplate redis, RestClient.Builder http, @Value("${supplier.base-url}") String url) {
        this.redis = redis;
        this.supplier = http.baseUrl(url).build();
    }

    record Quote(String sku, Integer quantity) {
    }

    /** The supplier answers the stock in Protobuf. */
    @PostMapping("/quotes")
    ResponseEntity<Map<String, Object>> quote(@RequestBody Quote quote) {
        if (quote.sku() == null || quote.quantity() == null) {
            return ResponseEntity.badRequest().body(Map.of("error", "sku and quantity are required"));
        }
        String price = redis.opsForValue().get("price:" + quote.sku());
        if (price == null) {
            return ResponseEntity.status(404).body(Map.of("error", "no price for " + quote.sku()));
        }
        int available;
        try {
            available = available(supplier.get().uri("/stock/{sku}", quote.sku()).retrieve().body(byte[].class));
        } catch (IOException e) {
            return ResponseEntity.status(502).body(Map.of("error", "the supplier did not answer a stock"));
        }
        return ResponseEntity.ok(Map.of("sku", quote.sku(), "total", Double.parseDouble(price) * quote.quantity(),
                "available", available >= quote.quantity()));
    }

    /** Reads the field 2 of the message Stock (see supplier/stock.proto); the rest is left out. */
    private static int available(byte[] message) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(message == null ? new byte[0] : message);
        int available = 0;
        for (int tag = in.readTag(); tag != 0; tag = in.readTag()) {
            if (tag >>> 3 == 2) {
                available = in.readInt32();
            } else {
                in.skipField(tag);
            }
        }
        return available;
    }
}
