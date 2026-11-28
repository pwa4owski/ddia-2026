package ru.ddia.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.ddia.kafka.event.Event;
import ru.ddia.kafka.event.EventCodec;

import java.sql.SQLException;

final class RecordWork {
    private static final Logger LOG = LoggerFactory.getLogger(RecordWork.class);
    private static final int POISON_ATTEMPTS = 3;

    private final ConsumerRecord<String, String> source;
    private final Event event;
    private boolean processed;
    private ProducerRecord<String, String> deadLetter;
    private boolean durable;

    RecordWork(ConsumerRecord<String, String> source, EventCodec codec) {
        this.source = source;
        this.event = codec.decode(source.value());
    }

    void finish(Process process, Store store, Publish publish) throws SQLException, InterruptedException {
        if (durable) {
            return;
        }
        if (!processed) {
            process(process);
        }
        if (deadLetter == null) {
            store.accept(event, source);
        } else {
            publish.accept(deadLetter);
        }
        durable = true;
    }

    boolean durable() {
        return durable;
    }

    OffsetAndMetadata nextOffset() {
        if (!durable) {
            throw new IllegalStateException("Source record is not durable");
        }
        return new OffsetAndMetadata(source.offset() + 1, source.leaderEpoch(), "");
    }

    long sourceOffset() {
        return source.offset();
    }

    private void process(Process process) throws InterruptedException {
        for (int attempt = 1; attempt <= POISON_ATTEMPTS; attempt++) {
            try {
                process.accept(event);
                processed = true;
                return;
            } catch (PoisonEventException failure) {
                LOG.warn("{}-{}@{}: poison event {} (attempt {}/{})",
                    source.topic(), source.partition(), source.offset(), event.eventId(), attempt, POISON_ATTEMPTS);
                if (attempt == POISON_ATTEMPTS) {
                    deadLetter = DeadLetterRecord.from(source, failure);
                }
            }
        }
        processed = true;
    }

    @FunctionalInterface
    interface Process {
        void accept(Event event) throws InterruptedException;
    }

    @FunctionalInterface
    interface Store {
        void accept(Event event, ConsumerRecord<String, String> source) throws SQLException;
    }

    @FunctionalInterface
    interface Publish {
        void accept(ProducerRecord<String, String> deadLetter) throws InterruptedException;
    }
}
