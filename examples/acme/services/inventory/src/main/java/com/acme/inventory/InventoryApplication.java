package com.acme.inventory;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@SpringBootApplication
public class InventoryApplication {
    public static void main(String[] args) {
        SpringApplication.run(InventoryApplication.class, args);
    }
}

@RestController
class InventoryController {

    record Stock(String sku, int available, BigDecimal unitPrice) {}
    record StockUpdate(int available, BigDecimal unitPrice) {}

    private final Map<String, Stock> stock = new ConcurrentHashMap<>(Map.of(
            "SKU-1", new Stock("SKU-1", 100, new BigDecimal("19.90")),
            "SKU-2", new Stock("SKU-2", 3, new BigDecimal("249.00")),
            "SKU-3", new Stock("SKU-3", 0, new BigDecimal("5.50"))));

    @GetMapping("/inventory/{sku}")
    Stock get(@PathVariable String sku) {
        Stock s = stock.get(sku);
        if (s == null) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        return s;
    }

    /** Used by .flowyard hooks to prepare data before scenarios. */
    @PutMapping("/inventory/{sku}")
    Stock put(@PathVariable String sku, @RequestBody StockUpdate update) {
        Stock s = new Stock(sku, update.available(), update.unitPrice());
        stock.put(sku, s);
        return s;
    }
}
