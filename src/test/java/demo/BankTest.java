package demo;

import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import static org.junit.jupiter.api.Assertions.*;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {"spring.datasource.url=jdbc:h2:mem:test", "logging.level.root=WARN"})
@EmbeddedKafka(partitions=6, topics=Bank.TOPIC, kraft=true)
@DirtiesContext
class BankTest {
    @Autowired TestRestTemplate api;
    @Autowired Inbox inbox;
    @Autowired JdbcTemplate db;

    @Test void throughBroker() throws Exception {
        var e = new Bank.Event(UUID.randomUUID(), Bank.Signal.TIMEOUT);
        String url = "/cases/" + e.id();
        assertEquals(404, api.getForEntity(url,String.class).getStatusCode().value());
        for (int i=0; i<2; i++)
            assertEquals(202, api.postForEntity("/signals",e,String.class).getStatusCode().value());
        await().atMost(30,TimeUnit.SECONDS).untilAsserted(() ->
            assertEquals(200, api.getForEntity(url,String.class).getStatusCode().value()));
        assertEquals(e, api.getForObject(url,Bank.Event.class));
        if (Boolean.getBoolean("localModel")) {
            Process agent = new ProcessBuilder("python3","agent.py",e.id().toString(),"--port",
                String.valueOf(api.getRestTemplate().getUriTemplateHandler().expand("/").getPort()),"--live")
                .redirectErrorStream(true).start();
            if (!agent.waitFor(90,TimeUnit.SECONDS)) {
                agent.destroyForcibly();
                fail("Inference timeout");
            }
            String output = new String(agent.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
            assertEquals(0,agent.exitValue(),output);
            assertTrue(output.contains("P02@3"),output);
            System.out.println(output);
        }
        api.postForEntity("/signals",new Bank.Event(e.id(),Bank.Signal.DISPUTE),String.class);
        await().atMost(15,TimeUnit.SECONDS).untilAsserted(() ->
            assertEquals(409, api.getForEntity(url,String.class).getStatusCode().value()));
    }

    @Test void rejectsMissingFields() {
        assertEquals(400,api.postForEntity("/signals",java.util.Map.of("signal","TIMEOUT"),String.class)
            .getStatusCode().value());
    }

    @Autowired org.springframework.kafka.core.KafkaTemplate<String,String> kafka;

    @Test void brokerBurst() throws Exception {
        var ids = IntStream.range(0,250).mapToObj(i -> UUID.randomUUID().toString()).toList();
        long start = System.nanoTime();
        var writes = IntStream.range(0,1000).mapToObj(i ->
            kafka.send(Bank.TOPIC, ids.get(i % ids.size()), "DUPLICATE_CAPTURE")).toList();
        for (var write : writes) write.get(30,TimeUnit.SECONDS);
        // A sentinel on each partition bounds the replay window, including duplicate records.
        var sentinels = IntStream.range(0,6).mapToObj(i -> UUID.randomUUID().toString()).toList();
        for (int i=0; i<6; i++)
            kafka.send(Bank.TOPIC,i,sentinels.get(i),"UNKNOWN").get(10,TimeUnit.SECONDS);
        await().atMost(45,TimeUnit.SECONDS).untilAsserted(() -> {
            for (String id : sentinels)
                assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM cases WHERE event_id=?",Integer.class,id));
        });
        assertEquals(250, db.queryForObject("SELECT COUNT(*) FROM cases WHERE signal='DUPLICATE_CAPTURE'",Integer.class));
        System.out.println("BENCH 1000 Kafka records through sentinels in " + (System.nanoTime()-start)/1000000 + " ms");
    }

    @Test void parallelReplay() {
        var events = IntStream.range(0,500).mapToObj(i ->
            new Bank.Event(UUID.randomUUID(),Bank.Signal.DISPUTE)).toList();
        long start = System.nanoTime();
        IntStream.range(0,2000).parallel().forEach(i -> inbox.save(events.get(i%500)));
        long elapsed = (System.nanoTime()-start)/1000000;
        System.out.println("BENCH 2000 inbox writes in " + elapsed + " ms");
        assertEquals(500,db.queryForObject("SELECT COUNT(*) FROM cases WHERE signal='DISPUTE'",Integer.class));
    }
}
