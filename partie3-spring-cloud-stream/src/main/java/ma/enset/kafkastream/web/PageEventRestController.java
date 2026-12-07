package ma.enset.kafkastream.web;

import ma.enset.kafkastream.entities.PageEvent;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.springframework.cloud.stream.binder.kafka.streams.InteractiveQueryService;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

@RestController
public class PageEventRestController {
    private final StreamBridge streamBridge;
    private final InteractiveQueryService interactiveQueryService;
    private final Random random = new Random();

    public PageEventRestController(StreamBridge streamBridge, InteractiveQueryService interactiveQueryService) {
        this.streamBridge = streamBridge;
        this.interactiveQueryService = interactiveQueryService;
    }

    /** Service Producer : publie un PageEvent dans le topic choisi. Ex : GET /publish/T2/P1 */
    @GetMapping("/publish/{topic}/{name}")
    public PageEvent publish(@PathVariable String topic, @PathVariable String name) {
        PageEvent pageEvent = new PageEvent(name, Math.random() > 0.5 ? "U1" : "U2", new Date(), random.nextInt(9000));
        streamBridge.send(topic, pageEvent);
        return pageEvent;
    }

    /**
     * Resultats du stream en temps reel (Server-Sent Events) : chaque seconde, nombre de visites
     * par page sur les 5 dernieres secondes, lu dans le store "page-count" de Kafka Streams.
     * Pour chaque page on garde la derniere fenetre terminee (fin <= maintenant).
     */
    @GetMapping(value = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Map<String, Long>> analytics() {
        return Flux.interval(Duration.ofSeconds(1)).map(seq -> {
            Map<String, Long> counts = new HashMap<>();
            Map<String, Long> windowEnds = new HashMap<>();
            ReadOnlyWindowStore<String, Long> windowStore;
            try {
                windowStore = interactiveQueryService.getQueryableStore("page-count", QueryableStoreTypes.windowStore());
            } catch (InvalidStateStoreException e) {
                return counts; // Kafka Streams pas encore pret (demarrage / rebalancing)
            }
            Instant now = Instant.now();
            // fetchAll filtre sur le debut des fenetres : une fenetre de 5 s terminee a commence il y a au moins 5 s
            try (KeyValueIterator<Windowed<String>, Long> fetchAll = windowStore.fetchAll(now.minusSeconds(7), now)) {
                while (fetchAll.hasNext()) {
                    KeyValue<Windowed<String>, Long> next = fetchAll.next();
                    long end = next.key.window().end();
                    String page = next.key.key();
                    if (end <= now.toEpochMilli() && end > windowEnds.getOrDefault(page, 0L)) {
                        windowEnds.put(page, end);
                        counts.put(page, next.value);
                    }
                }
            }
            return counts;
        });
    }
}
