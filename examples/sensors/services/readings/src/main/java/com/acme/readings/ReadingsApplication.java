package com.acme.readings;

import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.loadbalancer.LoadBalanced;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.server.ResponseStatusException;

/** readings keeps every temperature in CrateDB, and those above the limit (a key of Consul) in PostgreSQL too. */
@SpringBootApplication
public class ReadingsApplication {
    public static void main(String[] args) {
        SpringApplication.run(ReadingsApplication.class, args);
    }

    @Configuration
    static class Clients {
        @Bean
        @LoadBalanced // the host of a URL is the name of a service in Consul
        RestClient.Builder clients() {
            return RestClient.builder();
        }
    }

    record Reading(String deviceId, double celsius) {}

    record Device(String id, String room) {}

    @RestController
    static class Readings {
        private final JdbcTemplate postgres;
        private final JdbcTemplate crate;
        private final RestClient devices;
        private final double limit;

        Readings(JdbcTemplate postgres, RestClient.Builder clients, @Value("${readings.limit}") double limit,
                @Value("${CRATE_URL}") String crateUrl, @Value("${CRATE_USER}") String crateUser) {
            this.postgres = postgres;
            this.crate = new JdbcTemplate(new DriverManagerDataSource(crateUrl, crateUser, ""));
            this.devices = clients.baseUrl("http://devices").build();
            this.limit = limit;
            postgres.execute("CREATE TABLE IF NOT EXISTS alerts (device_id TEXT NOT NULL, celsius DOUBLE PRECISION NOT NULL)");
        }

        @PostMapping("/readings")
        @ResponseStatus(HttpStatus.CREATED)
        Map<String, Boolean> add(@RequestBody Reading reading) {
            Device device;
            try {
                device = devices.get().uri("/devices/{id}", reading.deviceId()).retrieve().body(Device.class);
            } catch (HttpClientErrorException.NotFound e) {
                throw new ResponseStatusException(HttpStatus.valueOf(422), "no such device");
            }
            crate.update("INSERT INTO readings (device_id, room, celsius, at) VALUES (?, ?, ?, now())",
                    reading.deviceId(), device.room(), reading.celsius());
            boolean alert = reading.celsius() > limit;
            if (alert) {
                postgres.update("INSERT INTO alerts VALUES (?, ?)", reading.deviceId(), reading.celsius());
            }
            return Map.of("alert", alert);
        }
    }
}
