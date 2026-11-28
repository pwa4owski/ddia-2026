package ru.ddia.kafka.observability;

import ru.ddia.kafka.event.Event;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.UUID;

public final class ProducerJournal implements AutoCloseable {
    static final String PRODUCER_PREFIX = "producer-";
    static final String REBALANCE_PREFIX = "rebalance-";

    private final FileChannel file;

    private ProducerJournal(FileChannel file) {
        this.file = file;
    }

    public static ProducerJournal open(Path directory) throws IOException {
        Files.createDirectories(directory);
        var path = directory.resolve(PRODUCER_PREFIX + UUID.randomUUID());
        return new ProducerJournal(FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE));
    }

    public static void recordRebalance(Path directory, int generation) throws IOException {
        if (generation < 0) {
            return;
        }
        Files.createDirectories(directory);
        try {
            Files.createFile(directory.resolve(REBALANCE_PREFIX + generation));
        } catch (FileAlreadyExistsException ignored) {
            // Every group member may observe the same generation.
        }
    }

    public void produced(Event event) throws IOException {
        append("G\t" + event.eventId() + "\t" + event.userId() + "\t" + event.seq());
    }

    public void acked(UUID eventId) throws IOException {
        append("A\t" + eventId);
    }

    public void failed(UUID eventId) throws IOException {
        append("F\t" + eventId);
    }

    private void append(String line) throws IOException {
        var bytes = ByteBuffer.wrap((line + "\n").getBytes(StandardCharsets.UTF_8));
        while (bytes.hasRemaining()) {
            file.write(bytes);
        }
        file.force(true);
    }

    @Override
    public void close() throws IOException {
        file.close();
    }
}
