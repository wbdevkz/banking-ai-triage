package demo;

import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@SpringBootApplication
@RestController
public class Bank {
    static final String TOPIC = "payment.signals.v1";
    enum Signal { DUPLICATE_CAPTURE, TIMEOUT, DISPUTE, UNKNOWN }
    record Event(UUID id, Signal signal) {
        Event {
            if (id == null || signal == null) throw new IllegalArgumentException("Required fields missing");
        }
    }

    private final KafkaTemplate<String, String> kafka;
    private final Inbox inbox;

    Bank(KafkaTemplate<String, String> kafka, Inbox inbox) {
        this.kafka = kafka;
        this.inbox = inbox;
    }

    public static void main(String[] args) {
        SpringApplication.run(Bank.class, args);
    }

    @Bean
    NewTopic signals() {
        return TopicBuilder.name(TOPIC).partitions(6).replicas(1).build();
    }

    @PostMapping("/signals")
    @ResponseStatus(HttpStatus.ACCEPTED)
    Event publish(@RequestBody Event event) {
        try {
            kafka.send(TOPIC, event.id().toString(), event.signal().name()).get(5, TimeUnit.SECONDS);
            return event;
        } catch (Exception e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Retry with the same id", e);
        }
    }

    @GetMapping("/cases/{id}")
    Event get(@PathVariable UUID id) {
        return inbox.read(id);
    }
}

@Service
class Inbox {
    private final JdbcTemplate db;
    Inbox(JdbcTemplate db) { this.db = db; }

    @KafkaListener(topics = Bank.TOPIC, groupId = "triage-v1", concurrency = "3")
    void consume(org.apache.kafka.clients.consumer.ConsumerRecord<String, String> record) {
        save(new Bank.Event(UUID.fromString(record.key()), Bank.Signal.valueOf(record.value())));
    }

    void save(Bank.Event event) {
        String id = event.id().toString();
        try {
            db.update("INSERT INTO cases(event_id,signal) VALUES (?,?)", id, event.signal().name());
        } catch (DuplicateKeyException duplicate) {
            String previous = db.queryForObject("SELECT signal FROM cases WHERE event_id=?", String.class, id);
            if (!event.signal().name().equals(previous)) {
                db.update("MERGE INTO conflicts(event_id,signal) KEY(event_id,signal) VALUES (?,?)",
                          id, event.signal().name());
            }
        }
    }

    Bank.Event read(UUID id) {
        var signals = db.queryForList("""
            SELECT CASE WHEN EXISTS (SELECT 1 FROM conflicts WHERE event_id=c.event_id)
                        THEN 'CONFLICT' ELSE signal END
            FROM cases c WHERE event_id=?
            """, String.class, id.toString());
        if (signals.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        if (signals.get(0).equals("CONFLICT")) throw new ResponseStatusException(HttpStatus.CONFLICT);
        return new Bank.Event(id, Bank.Signal.valueOf(signals.get(0)));
    }
}
