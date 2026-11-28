package ru.ddia.kafka.verify;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.serialization.StringDeserializer;
import ru.ddia.kafka.event.Event;
import ru.ddia.kafka.event.EventCodec;

import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;

final class KafkaSnapshotReader implements AutoCloseable {
    private static final Duration IO_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);

    private final KafkaConsumer<String, String> consumer;
    private final String brokers;
    private final EventCodec codec;
    private final Duration scanTimeout;

    KafkaSnapshotReader(String brokers, EventCodec codec, Duration scanTimeout) {
        this.brokers = brokers;
        this.codec = codec;
        this.scanTimeout = scanTimeout;
        this.consumer = new KafkaConsumer<>(Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
            ConsumerConfig.CLIENT_ID_CONFIG, "hw3-verify",
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
            ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none",
            ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) IO_TIMEOUT.toMillis()
        ), new StringDeserializer(), new StringDeserializer());
    }

    Bounds bounds(String topic) {
        Set<TopicPartition> partitions = consumer.partitionsFor(topic, IO_TIMEOUT).stream()
            .map(info -> new TopicPartition(topic, info.partition()))
            .collect(Collectors.toSet());
        if (partitions.isEmpty()) {
            throw new IllegalStateException("No partitions for " + topic);
        }
        return new Bounds(consumer.beginningOffsets(partitions, IO_TIMEOUT), consumer.endOffsets(partitions, IO_TIMEOUT));
    }

    Map<TopicPartition, OffsetAndMetadata> groupOffsets(String group)
        throws InterruptedException, ExecutionException, java.util.concurrent.TimeoutException {
        var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers));
        try {
            return admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                .get(IO_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof GroupIdNotFoundException) {
                return Map.of();
            }
            throw failure;
        } finally {
            admin.close(CLOSE_TIMEOUT);
        }
    }

    void read(Bounds bounds, Consumer<Event> receive) {
        var remaining = new HashSet<TopicPartition>();
        bounds.end().forEach((partition, end) -> {
            if (bounds.beginning().get(partition) < end) {
                remaining.add(partition);
            }
        });
        if (remaining.isEmpty()) {
            return;
        }
        consumer.assign(remaining);
        remaining.forEach(partition -> consumer.seek(partition, bounds.beginning().get(partition)));

        long deadline = System.nanoTime() + scanTimeout.toNanos();
        while (!remaining.isEmpty()) {
            if (System.nanoTime() - deadline >= 0) {
                throw new IllegalStateException("Kafka scan timed out with remaining partitions " + remaining);
            }
            for (var record : consumer.poll(POLL_TIMEOUT)) {
                var partition = new TopicPartition(record.topic(), record.partition());
                if (record.offset() < bounds.end().get(partition)) {
                    receive.accept(codec.decode(record.value()));
                }
            }
            var iterator = remaining.iterator();
            while (iterator.hasNext()) {
                var partition = iterator.next();
                if (consumer.position(partition, IO_TIMEOUT) >= bounds.end().get(partition)) {
                    consumer.pause(Set.of(partition));
                    iterator.remove();
                }
            }
        }
    }

    @Override
    public void close() {
        consumer.close(CloseOptions.timeout(CLOSE_TIMEOUT));
    }

    record Bounds(Map<TopicPartition, Long> beginning, Map<TopicPartition, Long> end) {
        boolean hasExpiredOffsets() {
            return beginning.values().stream().anyMatch(offset -> offset > 0);
        }
    }
}
