package ru.ddia.kafka.producer;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import ru.ddia.kafka.event.Event;
import ru.ddia.kafka.event.EventCodec;
import ru.ddia.kafka.observability.ProducerJournal;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.random.RandomGenerator;

@Component
@Profile("producer")
public final class EventProducer implements ApplicationRunner {
    private static final Logger LOG = LoggerFactory.getLogger(EventProducer.class);
    private static final String TOPIC = "events";

    private final String bootstrapServers;
    private final String producerId;
    private final KeyMode keyMode;
    private final long intervalNanos;
    private final EventGenerator generator;
    private final EventCodec codec;
    private final Path observabilityDir;
    private final CountDownLatch stopRequested = new CountDownLatch(1);
    private final CountDownLatch finished = new CountDownLatch(1);
    private volatile Thread worker;

    public EventProducer(@Value("${hw3.bootstrap-servers}") String bootstrapServers,
                         @Value("${hw3.producer-id}") String producerId,
                         @Value("${hw3.key-mode}") String keyMode,
                         @Value("${hw3.events-per-second}") int rate,
                         @Value("${hw3.users-per-producer}") int users,
                         @Value("${hw3.poison-rate}") double poisonRate,
                         @Value("${hw3.observability-dir}") String observabilityDir,
                         EventCodec codec) {
        if (rate < 1 || rate > 1_000_000_000) {
            throw new IllegalArgumentException("EVENTS_PER_SECOND must be between 1 and 1000000000");
        }
        this.bootstrapServers = bootstrapServers;
        this.producerId = producerId;
        this.keyMode = KeyMode.parse(keyMode);
        this.intervalNanos = TimeUnit.SECONDS.toNanos(1) / rate;
        this.generator = new EventGenerator(producerId, UUID.randomUUID().toString(), users, poisonRate,
            Clock.systemUTC(), RandomGenerator.getDefault());
        this.codec = codec;
        this.observabilityDir = Path.of(observabilityDir);
    }

    @Override
    public void run(ApplicationArguments args) throws InterruptedException, IOException {
        worker = Thread.currentThread();
        try {
            if (stopping()) {
                return;
            }
            runProducer();
        } finally {
            finished.countDown();
        }
    }

    private void runProducer() throws InterruptedException, IOException {
        var client = new KafkaProducer<String, String>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
            ProducerConfig.CLIENT_ID_CONFIG, producerId,
            ProducerConfig.ACKS_CONFIG, "all",
            ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
            ProducerConfig.MAX_BLOCK_MS_CONFIG, 3_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 25_000
        ), new StringSerializer(), new StringSerializer());
        LOG.info("{}: генерация в {}, режим ключа {}", producerId, TOPIC, keyMode);
        try (var journal = ProducerJournal.open(observabilityDir)) {
            while (!stopping()) {
                long startedAt = System.nanoTime();
                var event = generator.next();
                if (stopping()) {
                    break;
                }
                journal.produced(event);
                send(client, journal, event);
                long remaining = intervalNanos - (System.nanoTime() - startedAt);
                if (remaining > 0) {
                    stopRequested.await(remaining, TimeUnit.NANOSECONDS);
                }
            }
            client.flush();
            LOG.info("{}: генерация остановлена, flush завершён", producerId);
        } finally {
            client.close(Duration.ofSeconds(3));
        }
    }

    private void send(KafkaProducer<String, String> client, ProducerJournal journal, Event event)
        throws InterruptedException, IOException {
        var record = new ProducerRecord<>(TOPIC, keyMode.key(event), codec.encode(event));
        try {
            var metadata = client.send(record).get();
            LOG.debug("{}: подтверждено {} seq={} -> {}-{}@{}", producerId, event.eventId(), event.seq(),
                metadata.topic(), metadata.partition(), metadata.offset());
        } catch (ExecutionException | KafkaException failure) {
            Throwable cause = failure instanceof ExecutionException ? failure.getCause() : failure;
            try {
                journal.failed(event.eventId());
            } catch (IOException journalFailure) {
                cause.addSuppressed(journalFailure);
            }
            throw new IllegalStateException("Producer %s could not confirm event %s user=%s seq=%d in %s"
                .formatted(producerId, event.eventId(), event.userId(), event.seq(), TOPIC), cause);
        }
        journal.acked(event.eventId());
    }

    private boolean stopping() {
        return stopRequested.getCount() == 0;
    }

    @PreDestroy
    public void stop() throws InterruptedException {
        stopRequested.countDown();
        if (worker != null && worker != Thread.currentThread() && !finished.await(35, TimeUnit.SECONDS)) {
            LOG.warn("{}: таймаут ожидания завершения продюсера", producerId);
        }
    }
}
