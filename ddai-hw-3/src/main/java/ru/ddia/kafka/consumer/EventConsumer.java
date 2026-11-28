package ru.ddia.kafka.consumer;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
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
import ru.ddia.kafka.sink.PostgresSink;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

@Component
@Profile("consumer")
public final class EventConsumer implements ApplicationRunner {
    private static final Logger LOG = LoggerFactory.getLogger(EventConsumer.class);
    private static final String SOURCE = "events";
    private static final String GROUP_ID = "events-processor";
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(250);
    private static final Duration COMMIT_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(3);

    private final String bootstrapServers;
    private final String consumerId;
    private final long retryDelayMs;
    private final EventCodec codec;
    private final PostgresSink sink;
    private final EventProcessor processor;
    private final Path observabilityDir;
    private final CountDownLatch stopRequested = new CountDownLatch(1);
    private final CountDownLatch finished = new CountDownLatch(1);
    private final Map<TopicPartition, Pending> pending = new HashMap<>();
    private volatile KafkaConsumer<String, String> activeConsumer;
    private volatile Thread worker;

    EventConsumer(@Value("${hw3.bootstrap-servers}") String bootstrapServers,
                  @Value("${hw3.consumer-id}") String consumerId,
                  @Value("${hw3.consumer-retry-ms}") long retryDelayMs,
                  @Value("${hw3.observability-dir}") String observabilityDir,
                  EventCodec codec, PostgresSink sink, EventProcessor processor) {
        if (retryDelayMs < 1 || retryDelayMs > 60_000) {
            throw new IllegalArgumentException("CONSUMER_RETRY_MS must be between 1 and 60000");
        }
        this.bootstrapServers = bootstrapServers;
        this.consumerId = consumerId;
        this.retryDelayMs = retryDelayMs;
        this.codec = codec;
        this.sink = sink;
        this.processor = processor;
        this.observabilityDir = Path.of(observabilityDir);
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        worker = Thread.currentThread();
        try {
            if (stopping()) {
                return;
            }
            sink.initialize();
            runClients();
        } catch (WakeupException | InterruptedException failure) {
            if (!stopping()) {
                throw failure;
            }
        } finally {
            finished.countDown();
        }
    }

    private void runClients() throws InterruptedException {
        var producer = dltProducer();
        try {
            var consumer = sourceConsumer();
            activeConsumer = consumer;
            try {
                consumer.subscribe(List.of(SOURCE), rebalanceListener(consumer));
                LOG.info("{}: subscribed to {} in {}", consumerId, SOURCE, GROUP_ID);
                while (!stopping()) {
                    retryReady(consumer, producer);
                    poll(consumer, producer);
                }
            } finally {
                activeConsumer = null;
                try {
                    commitCompleted(consumer, consumer.assignment());
                } finally {
                    consumer.close(CloseOptions.timeout(CLOSE_TIMEOUT));
                }
            }
        } finally {
            producer.close(CLOSE_TIMEOUT);
        }
    }

    private void poll(KafkaConsumer<String, String> consumer, KafkaProducer<String, String> producer)
        throws InterruptedException {
        if (stopping()) {
            return;
        }
        try {
            for (var record : consumer.poll(POLL_TIMEOUT)) {
                if (stopping()) {
                    break;
                }
                var partition = new TopicPartition(record.topic(), record.partition());
                if (pending.containsKey(partition)) {
                    // A rebalance can clear the local pause for a retained partition.
                    consumer.seek(partition, record.offset());
                    consumer.pause(Set.of(partition));
                    continue;
                }
                var work = new Pending(new RecordWork(record, codec), 0);
                pending.put(partition, work);
                finish(consumer, producer, partition, work);
            }
        } catch (RetriableException failure) {
            LOG.warn("{}: poll failed, retrying: {}", consumerId, failure.toString());
            stopRequested.await(retryDelayMs, TimeUnit.MILLISECONDS);
        }
    }

    private void retryReady(KafkaConsumer<String, String> consumer, KafkaProducer<String, String> producer)
        throws InterruptedException {
        long now = System.nanoTime();
        var ready = pending.entrySet().stream()
            .filter(entry -> now - entry.getValue().retryAtNanos() >= 0)
            .min(Comparator.comparingLong(entry -> entry.getValue().retryAtNanos()));
        if (ready.isPresent()) {
            var entry = ready.get();
            finish(consumer, producer, entry.getKey(), entry.getValue());
        }
    }

    private void finish(KafkaConsumer<String, String> consumer, KafkaProducer<String, String> producer,
                        TopicPartition partition, Pending pendingRecord) throws InterruptedException {
        var work = pendingRecord.work();
        try {
            work.finish(this::process, this::store, deadLetter -> publish(producer, deadLetter));
            consumer.commitSync(Map.of(partition, work.nextOffset()), COMMIT_TIMEOUT);
            pending.remove(partition);
            consumer.resume(Set.of(partition));
            LOG.debug("{}: committed {} -> {}", consumerId, partition, work.nextOffset().offset());
        } catch (SQLException | RetriableException | CommitFailedException | RebalanceInProgressException failure) {
            consumer.pause(Set.of(partition));
            pending.put(partition, new Pending(work, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(retryDelayMs)));
            LOG.warn("{}: retrying {}@{} after {} ms ({}): {}", consumerId, partition, work.sourceOffset(),
                retryDelayMs, work.durable() ? "commit" : "persist", failure.toString());
        }
    }

    private void process(Event event) throws InterruptedException {
        if (stopping()) {
            throw new InterruptedException("Consumer is stopping");
        }
        processor.process(event);
    }

    private void store(Event event, ConsumerRecord<String, String> source) throws SQLException {
        if (sink.save(event, consumerId, source)) {
            LOG.debug("{}: stored {} from {}-{}@{}", consumerId, event.eventId(),
                source.topic(), source.partition(), source.offset());
        } else {
            LOG.info("{}: discarded duplicate {} from {}-{}@{}", consumerId, event.eventId(),
                source.topic(), source.partition(), source.offset());
        }
    }

    private void publish(KafkaProducer<String, String> producer, ProducerRecord<String, String> deadLetter)
        throws InterruptedException {
        try {
            var ack = producer.send(deadLetter).get();
            LOG.info("{}: DLT acknowledged {}-{}@{}", consumerId, ack.topic(), ack.partition(), ack.offset());
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof KafkaException kafkaFailure) {
                throw kafkaFailure;
            }
            throw new KafkaException("DLT publish failed", failure.getCause());
        }
    }

    private ConsumerRebalanceListener rebalanceListener(KafkaConsumer<String, String> consumer) {
        return new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                try {
                    commitCompleted(consumer, partitions);
                } finally {
                    partitions.forEach(pending::remove);
                    LOG.info("{}: revoked {}", consumerId, partitions);
                }
            }

            @Override
            public void onPartitionsLost(Collection<TopicPartition> partitions) {
                partitions.forEach(pending::remove);
                LOG.warn("{}: lost {}", consumerId, partitions);
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                LOG.info("{}: assigned {}", consumerId, partitions);
                try {
                    ProducerJournal.recordRebalance(observabilityDir, consumer.groupMetadata().generationId());
                } catch (IOException failure) {
                    LOG.warn("{}: could not record group generation: {}", consumerId, failure.toString());
                }
            }
        };
    }

    private void commitCompleted(KafkaConsumer<String, String> consumer, Collection<TopicPartition> partitions) {
        var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
        for (var partition : partitions) {
            var record = pending.get(partition);
            if (record != null && record.work().durable()) {
                offsets.put(partition, record.work().nextOffset());
            }
        }
        if (offsets.isEmpty()) {
            return;
        }
        try {
            consumer.commitSync(offsets, COMMIT_TIMEOUT);
            offsets.keySet().forEach(pending::remove);
            LOG.info("{}: committed during revoke/stop: {}", consumerId, offsets);
        } catch (KafkaException failure) {
            LOG.warn("{}: could not commit during revoke/stop, records can be replayed: {}: {}",
                consumerId, offsets, failure.toString());
        }
    }

    private KafkaConsumer<String, String> sourceConsumer() {
        return new KafkaConsumer<>(Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
            ConsumerConfig.CLIENT_ID_CONFIG, consumerId,
            ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
            ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
            ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1
        ), new StringDeserializer(), new StringDeserializer());
    }

    private KafkaProducer<String, String> dltProducer() {
        return new KafkaProducer<>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
            ProducerConfig.CLIENT_ID_CONFIG, consumerId + "-dlt",
            ProducerConfig.ACKS_CONFIG, "all",
            ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
            ProducerConfig.MAX_BLOCK_MS_CONFIG, 3_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 12_000
        ), new StringSerializer(), new StringSerializer());
    }

    private boolean stopping() {
        return stopRequested.getCount() == 0;
    }

    @PreDestroy
    public void stop() throws InterruptedException {
        stopRequested.countDown();
        var consumer = activeConsumer;
        if (consumer != null) {
            consumer.wakeup();
        }
        if (worker != null && worker != Thread.currentThread() && !finished.await(35, TimeUnit.SECONDS)) {
            LOG.warn("{}: timed out waiting for consumer shutdown", consumerId);
        }
    }

    private record Pending(RecordWork work, long retryAtNanos) {}
}
