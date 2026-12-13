package com.acme.auditor;

import com.acme.common.Reviewer;
import com.acme.common.ReviewerKind;
import com.acme.ledger.EntryRecorded;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;

@SpringBootApplication
public class AuditorApplication {
    public static void main(String[] args) {
        SpringApplication.run(AuditorApplication.class, args);
    }
}

/** Acknowledges every entry, with the Avro serializers of Confluent and classes generated from the .avsc files. */
@Component
class Auditor {

    private final KafkaTemplate<String, EntryAcknowledged> kafka;

    Auditor(KafkaTemplate<String, EntryAcknowledged> kafka) {
        this.kafka = kafka;
    }

    @KafkaListener(topics = "entry-recorded")
    void onEntry(EntryRecorded entry) {
        kafka.send("entry-acknowledged", entry.getEntryId(), EntryAcknowledged.newBuilder()
                .setEntryId(entry.getEntryId())
                .setAmount(entry.getAmount())
                .setReviewedAt(Instant.now())
                .setTags(Map.of("kind", entry.getKind().name()))
                .setReviewer(new Reviewer("auditor", ReviewerKind.SYSTEM))
                .build());
    }
}
