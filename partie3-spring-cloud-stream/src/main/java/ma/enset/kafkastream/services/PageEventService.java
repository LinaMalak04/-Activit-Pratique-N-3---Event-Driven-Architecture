package ma.enset.kafkastream.services;

import ma.enset.kafkastream.entities.PageEvent;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Date;
import java.util.Random;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

@Service
public class PageEventService {
    private static final Random RANDOM = new Random();

    /** Service Consumer : affiche chaque evenement recu sur le topic T2. */
    @Bean
    public Consumer<PageEvent> pageEventConsumer() {
        return pageEvent -> {
            System.out.println("**********************");
            System.out.println("Consumer T2 -> " + pageEvent);
            System.out.println("**********************");
        };
    }

    /** Service Supplier : produit un evenement aleatoire (P1 ou P2) toutes les 200 ms vers T3. */
    @Bean
    public Supplier<PageEvent> pageEventSupplier() {
        return () -> new PageEvent(
                RANDOM.nextBoolean() ? "P1" : "P2",
                RANDOM.nextBoolean() ? "U1" : "U2",
                new Date(),
                10 + RANDOM.nextInt(10000));
    }

    /**
     * Data Analytics temps reel (Kafka Streams) : lit T3, garde les visites de plus de 100 ms,
     * compte le nombre de visites par page sur des fenetres de 5 secondes (glissantes, avancees de 1 s)
     * et ecrit le resultat dans T4. Les compteurs sont aussi stockes dans le store "page-count"
     * interroge par /analytics.
     */
    @Bean
    public Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamFunction() {
        return input -> input
                .filter((k, v) -> v.getDuration() > 100)
                .map((k, v) -> new KeyValue<>(v.getName(), 0L))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5)).advanceBy(Duration.ofSeconds(1)))
                .count(Materialized.as("page-count"))
                .toStream()
                .map((k, v) -> new KeyValue<>(k.key() + " " + k.window().startTime() + " -> " + k.window().endTime(), v));
    }
}
