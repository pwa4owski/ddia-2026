package ru.ddia.kafka.verify;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import ru.ddia.kafka.event.EventCodec;
import ru.ddia.kafka.observability.ProducerMetrics;
import tools.jackson.databind.json.JsonMapper;

import java.io.PrintStream;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Comparator;
import java.util.Map;

public final class VerifyCommand {
    private static final String SOURCE_TOPIC = "events";
    private static final String DLT_TOPIC = "events.dlt";
    private static final String GROUP = "events-processor";

    private VerifyCommand() {
    }

    public static int run(Map<String, String> env, PrintStream out, PrintStream err) {
        System.setProperty("logback.configurationFile", "verify-logback.xml");
        try {
            return verify(env, out);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            err.println("verify: проверка прервана");
        } catch (Exception failure) {
            err.println("verify: " + failure);
        }
        return 2;
    }

    private static int verify(Map<String, String> env, PrintStream out) throws Exception {
        var stats = new VerificationReport();
        long seconds = Long.parseLong(env.getOrDefault("VERIFY_READ_TIMEOUT_SECONDS", "120"));
        if (seconds < 1 || seconds > 3600) {
            throw new IllegalArgumentException("VERIFY_READ_TIMEOUT_SECONDS must be between 1 and 3600");
        }
        String brokers = required(env, "KAFKA_BOOTSTRAP_SERVERS");
        var codec = new EventCodec(JsonMapper.builder().build());
        var metrics = ProducerMetrics.read(Path.of(env.getOrDefault("OBSERVABILITY_DIR", "build/observability")),
            stats::observeSource);
        try (var reader = new KafkaSnapshotReader(brokers, codec, Duration.ofSeconds(seconds))) {
            var source = reader.bounds(SOURCE_TOPIC);
            var groupOffsets = reader.groupOffsets(GROUP);
            var deadLetters = reader.bounds(DLT_TOPIC);
            long lag = printLag(out, source, groupOffsets);

            reader.read(source, event -> {
                stats.observeSource(event.userId(), event.seq());
                metrics.observeKafka(event.eventId());
            });
            reader.read(deadLetters, event -> stats.observeDlt(event.eventId(), event.userId(), event.seq()));
            long duplicates = readSink(env, stats);

            boolean changed = !source.equals(reader.bounds(SOURCE_TOPIC))
                || !deadLetters.equals(reader.bounds(DLT_TOPIC));
            boolean expired = source.hasExpiredOffsets() || deadLetters.hasExpiredOffsets();
            boolean inconsistent = source.end().entrySet().stream().anyMatch(entry -> {
                var commit = groupOffsets.get(entry.getKey());
                return commit != null && commit.offset() > entry.getValue();
            });
            var report = stats.summarize();
            var counters = metrics.counters();
            boolean producersActive = Boolean.parseBoolean(env.get("VERIFY_PRODUCERS_ACTIVE"));
            boolean journalChanged = metrics.changedOrPartial();
            printMetrics(out, report, counters, duplicates, lag);
            printReport(out, report, duplicates);
            if (lag > 0 || changed || expired || inconsistent || producersActive || journalChanged) {
                out.printf("ИТОГ: INCOMPLETE (lag=%d, продюсеры активны=%s, Kafka менялась=%s, "
                        + "журнал неполон или менялся=%s, история усечена=%s, offset за концом=%s)%n",
                    lag, producersActive, changed, journalChanged, expired, inconsistent);
                out.println("Для итоговой проверки остановите генерацию и дождитесь обработки. Пропуски выше предварительные.");
                return 3;
            }
            if (report.users().isEmpty()) {
                out.println("ИТОГ: EMPTY (событий для проверки нет)");
                return 3;
            }
            if (report.missing() > 0 || report.inversions() > 0 || counters.missingInKafka() > 0) {
                out.println("ИТОГ: ISSUES");
                return 4;
            }
            out.println("ИТОГ: OK");
            return 0;
        }
    }

    private static void printMetrics(PrintStream out, VerificationReport.Summary report,
                                     ProducerMetrics.Counters counters, long duplicates, long lag) {
        out.printf("produced_total=%d producer_acked_total=%d producer_failed_total=%d%n",
            counters.produced(), counters.acked(), counters.failed());
        out.printf("processed_total=%d duplicates_total=%d dlt_total=%d consumer_lag=%d rebalance_total=%d%n",
            report.sinkRows(), duplicates, report.deadLetterRecords(), lag, counters.rebalances());
        out.printf("generated_missing_in_kafka=%d in_kafka_without_recorded_ack=%d source_without_journal=%d%n",
            counters.missingInKafka(), counters.unackedInKafka(), counters.withoutJournal());
        if (counters.withoutJournal() > 0) {
            out.println("Некоторые исходные записи не имеют журнала продюсера (старые или внешние события).");
        }
    }

    private static long printLag(PrintStream out, KafkaSnapshotReader.Bounds source,
                                 Map<TopicPartition, OffsetAndMetadata> offsets) {
        long total = 0;
        var partitions = source.end().keySet().stream()
            .sorted(Comparator.comparingInt(TopicPartition::partition)).toList();
        for (var partition : partitions) {
            long end = source.end().get(partition);
            var commit = offsets.get(partition);
            long start = source.beginning().get(partition);
            long next = commit == null ? start : Math.max(start, commit.offset());
            long lag = Math.max(0, end - next);
            total += lag;
            String displayed = commit == null ? "нет" : Long.toString(commit.offset());
            out.printf("%s: committed=%s end=%d lag=%d%n", partition, displayed, end, lag);
        }
        return total;
    }

    private static long readSink(Map<String, String> env, VerificationReport stats) throws SQLException {
        try (var connection = DriverManager.getConnection(required(env, "DB_URL"), required(env, "DB_USER"),
            env.getOrDefault("DB_PASSWORD", ""))) {
            connection.setReadOnly(true);
            connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            connection.setAutoCommit(false);
            long duplicates;
            try (var statement = connection.prepareStatement("""
                SELECT value FROM sink_counters WHERE name = 'duplicates'
                """)) {
                statement.setQueryTimeout(10);
                try (var rows = statement.executeQuery()) {
                    if (!rows.next()) {
                        throw new SQLException("Missing duplicates counter");
                    }
                    duplicates = rows.getLong(1);
                }
            }
            try (var statement = connection.prepareStatement("""
                SELECT user_id, seq FROM processed_events ORDER BY row_id
                """)) {
                statement.setFetchSize(1000);
                statement.setQueryTimeout(30);
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) {
                        stats.observeSink(rows.getString(1), rows.getLong(2));
                    }
                }
            }
            connection.commit();
            return duplicates;
        }
    }

    private static void printReport(PrintStream out, VerificationReport.Summary report, long duplicates) {
        for (var user : report.users()) {
            out.printf("%s: seq 1..%d, пропусков=%d, инверсий=%d",
                user.userId(), user.maxSeq(), user.missing(), user.inversions());
            if (user.missing() > 0) {
                out.printf(", первые диапазоны: %s", String.join(", ", user.gapExamples()));
            }
            out.println();
        }
        out.printf("Пользователи=%d, PostgreSQL=%d, уникальных DLT=%d%n",
            report.users().size(), report.sinkRows(), report.dltEvents());
        out.printf("Пропущено seq=%d, отклонено дублей=%d, инверсий=%d%n",
            report.missing(), duplicates, report.inversions());
    }

    private static String required(Map<String, String> env, String name) {
        String value = env.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing environment variable " + name);
        }
        return value;
    }
}
