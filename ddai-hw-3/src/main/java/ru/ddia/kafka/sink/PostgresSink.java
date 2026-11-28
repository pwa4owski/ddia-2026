package ru.ddia.kafka.sink;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import ru.ddia.kafka.event.Event;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

@Component
@Profile("consumer")
public final class PostgresSink {
    private final String url;
    private final String user;
    private final String password;

    public PostgresSink(@Value("${hw3.db-url}") String url, @Value("${hw3.db-user}") String user,
                        @Value("${hw3.db-password}") String password) {
        this.url = url;
        this.user = user;
        this.password = password;
    }

    public void initialize() throws IOException, SQLException {
        String schema;
        try (var input = new ClassPathResource("db/001-sink.sql").getInputStream()) {
            schema = new String(input.readAllBytes(), StandardCharsets.UTF_8);
        }
        try (var connection = open(); var statement = connection.createStatement()) {
            statement.setQueryTimeout(10);
            try {
                // Separate advisory-lock namespace from the locks used for writes.
                statement.execute("SELECT pg_advisory_xact_lock(4384603, 1)");
                statement.execute(schema);
                connection.commit();
            } catch (SQLException | RuntimeException failure) {
                rollback(connection, failure);
                throw failure;
            }
        }
    }

    public boolean save(Event event, String consumerId, ConsumerRecord<String, String> source) throws SQLException {
        try (var connection = open()) {
            try {
                lockUser(connection, event.userId());
                boolean inserted = insert(connection, event, consumerId, source);
                if (!inserted) {
                    countDuplicate(connection);
                }
                connection.commit();
                return inserted;
            } catch (SQLException | RuntimeException failure) {
                rollback(connection, failure);
                throw failure;
            }
        }
    }

    private static void lockUser(Connection connection, String userId) throws SQLException {
        // Hold the lock until commit so row_id reflects the write order for this user.
        try (var statement = connection.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
            statement.setQueryTimeout(5);
            statement.setString(1, userId);
            statement.executeQuery().close();
        }
    }

    private static boolean insert(Connection connection, Event event, String consumerId,
                                  ConsumerRecord<String, String> source) throws SQLException {
        try (var statement = connection.prepareStatement("""
            INSERT INTO processed_events (event_id, user_id, seq, consumer_id, kafka_topic, kafka_partition, kafka_offset)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (event_id) DO NOTHING
            """)) {
            statement.setQueryTimeout(5);
            statement.setObject(1, event.eventId());
            statement.setString(2, event.userId());
            statement.setLong(3, event.seq());
            statement.setString(4, consumerId);
            statement.setString(5, source.topic());
            statement.setInt(6, source.partition());
            statement.setLong(7, source.offset());
            return statement.executeUpdate() == 1;
        }
    }

    private static void countDuplicate(Connection connection) throws SQLException {
        try (var statement = connection.prepareStatement("""
            UPDATE sink_counters SET value = value + 1 WHERE name = 'duplicates'
            """)) {
            statement.setQueryTimeout(5);
            if (statement.executeUpdate() != 1) {
                throw new SQLException("Missing duplicates counter");
            }
        }
    }

    private Connection open() throws SQLException {
        var connection = DriverManager.getConnection(url, user, password);
        try {
            connection.setAutoCommit(false);
            return connection;
        } catch (SQLException failure) {
            try {
                connection.close();
            } catch (SQLException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    private static void rollback(Connection connection, Exception failure) {
        try {
            connection.rollback();
        } catch (SQLException rollbackFailure) {
            failure.addSuppressed(rollbackFailure);
        }
    }
}
