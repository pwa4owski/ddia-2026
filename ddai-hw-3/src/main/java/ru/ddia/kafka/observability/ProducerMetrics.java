package ru.ddia.kafka.observability;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.ObjLongConsumer;

public final class ProducerMetrics {
    private final Path directory;
    private final Map<Path, Long> initialFiles;
    private final Map<UUID, Delivery> generated = new HashMap<>();
    private long withoutJournal;
    private long rebalances;
    private boolean partialLine;

    private ProducerMetrics(Path directory) throws IOException {
        this.directory = directory;
        this.initialFiles = files(directory);
    }

    public static ProducerMetrics read(Path directory, ObjLongConsumer<String> expectSequence) throws IOException {
        var metrics = new ProducerMetrics(directory);
        for (var entry : metrics.initialFiles.entrySet()) {
            if (producerFile(entry.getKey())) {
                metrics.readJournal(entry.getKey(), entry.getValue(), expectSequence);
            } else {
                metrics.rebalances++;
            }
        }
        return metrics;
    }

    public void observeKafka(UUID eventId) {
        var delivery = generated.get(eventId);
        if (delivery == null) {
            withoutJournal++;
        } else {
            delivery.inKafka = true;
        }
    }

    public boolean changedOrPartial() throws IOException {
        return partialLine || !initialFiles.equals(files(directory));
    }

    public Counters counters() {
        long acked = 0;
        long failed = 0;
        long missing = 0;
        long unackedInKafka = 0;
        for (var delivery : generated.values()) {
            if (delivery.result == 'A') {
                acked++;
            } else if (delivery.result == 'F') {
                failed++;
            }
            if (!delivery.inKafka) {
                missing++;
            } else if (delivery.result != 'A') {
                unackedInKafka++;
            }
        }
        return new Counters(generated.size(), acked, failed, missing, unackedInKafka, withoutJournal, rebalances);
    }

    private void readJournal(Path file, long length, ObjLongConsumer<String> expectSequence) throws IOException {
        try (var input = new BufferedInputStream(Files.newInputStream(file))) {
            var line = new ByteArrayOutputStream(128);
            for (long i = 0; i < length; i++) {
                int value = input.read();
                if (value < 0) {
                    throw new IOException("Journal shortened during read: " + file.getFileName());
                }
                if (value == '\n') {
                    observeLine(line.toString(StandardCharsets.UTF_8), expectSequence);
                    line.reset();
                } else {
                    line.write(value);
                }
            }
            partialLine |= line.size() > 0;
        }
    }

    private void observeLine(String line, ObjLongConsumer<String> expectSequence) throws IOException {
        String[] fields = line.split("\\t", -1);
        if (fields.length == 4 && fields[0].equals("G")) {
            UUID id = UUID.fromString(fields[1]);
            long sequence = Long.parseLong(fields[3]);
            if (sequence < 1 || fields[2].isBlank() || generated.putIfAbsent(id, new Delivery()) != null) {
                throw new IOException("Invalid generated event in producer journal");
            }
            expectSequence.accept(fields[2], sequence);
        } else if (fields.length == 2 && (fields[0].equals("A") || fields[0].equals("F"))) {
            var delivery = generated.get(UUID.fromString(fields[1]));
            if (delivery == null || delivery.result != 0) {
                throw new IOException("Invalid delivery result in producer journal");
            }
            delivery.result = fields[0].charAt(0);
        } else {
            throw new IOException("Invalid entry in producer journal");
        }
    }

    private static Map<Path, Long> files(Path directory) throws IOException {
        var result = new HashMap<Path, Long>();
        if (Files.notExists(directory)) {
            return result;
        }
        try (var entries = Files.newDirectoryStream(directory,
            path -> producerFile(path) || path.getFileName().toString().startsWith(ProducerJournal.REBALANCE_PREFIX))) {
            for (var path : entries) {
                result.put(path, Files.size(path));
            }
        }
        return result;
    }

    private static boolean producerFile(Path path) {
        return path.getFileName().toString().startsWith(ProducerJournal.PRODUCER_PREFIX);
    }

    private static final class Delivery {
        private char result;
        private boolean inKafka;
    }

    public record Counters(long produced, long acked, long failed, long missingInKafka, long unackedInKafka,
                           long withoutJournal, long rebalances) {}
}
