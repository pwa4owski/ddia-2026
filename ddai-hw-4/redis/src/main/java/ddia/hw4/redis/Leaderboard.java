package ddia.hw4.redis;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;

import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.resps.Tuple;

public final class Leaderboard {
    private static final DefaultJedisClientConfig CLIENT_CONFIG = DefaultJedisClientConfig.builder()
            .connectionTimeoutMillis(2_000)
            .socketTimeoutMillis(3_000)
            .build();

    public static void main(String[] args) throws InterruptedException, ExecutionException {
        try {
            if (args.length == 3 && args[0].equals("inspect")) {
                inspect(address(args));
                return;
            }
            if (args.length == 8 && args[0].equals("load")) {
                int operations = positiveInt(args[3], "operations");
                int workers = positiveInt(args[4], "workers");
                int players = positiveInt(args[5], "players");
                long seed = Long.parseLong(args[6]);
                int top = positiveInt(args[7], "top");
                if (workers > operations) {
                    throw new IllegalArgumentException("workers must be at most operations");
                }
                System.exit(load(address(args), operations, workers, players, seed, top));
            } else {
                throw new IllegalArgumentException("Usage: inspect <host> <port> or "
                        + "load <host> <port> <operations> <workers> <players> <seed> <top>");
            }
        } catch (IllegalArgumentException | JedisException | IllegalStateException e) {
            System.err.println(e.getMessage());
            System.exit(1);
        }
    }

    private static int positiveInt(String value, String name) {
        int number = Integer.parseInt(value);
        if (number <= 0) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return number;
    }

    private static HostAndPort address(String[] args) {
        int port = positiveInt(args[2], "port");
        if (port > 65_535 || args[1].isBlank()) {
            throw new IllegalArgumentException("Specify a host and a port from 1 to 65535");
        }
        return new HostAndPort(args[1], port);
    }

    private static Jedis connect(HostAndPort address) {
        return new Jedis(address, CLIENT_CONFIG);
    }

    private static void inspect(HostAndPort address) {
        try (Jedis jedis = connect(address)) {
            System.out.printf("Redis %s at %s%n", info(jedis.info("server")).get("redis_version"), address);
            snapshot(jedis).forEach((name, value) -> System.out.printf("%s=%s%n", name, value));
        }
    }

    private static int load(HostAndPort address, int operations, int workers, int players, long seed, int top)
            throws InterruptedException, ExecutionException {
        String key = "ddia:leaderboard:" + UUID.randomUUID();
        String[] members = new String[players];
        for (int i = 0; i < members.length; i++) {
            members[i] = String.format(Locale.ROOT, "player-%04d", i + 1);
        }

        long[] latencies = new long[operations];
        List<Callable<WorkerResult>> tasks = new ArrayList<>();
        for (int worker = 0; worker < workers; worker++) {
            int workerIndex = worker;
            tasks.add(() -> updateScores(address, key, members, latencies, workerIndex, workers, seed));
        }

        System.out.printf("Redis %s | operations=%d workers=%d players=%d seed=%d top=%d%n",
                address, operations, workers, players, seed, top);
        System.out.println("Leaderboard key: " + key);
        try (Jedis observer = connect(address)) {
            Map<String, String> before = snapshot(observer);
            int attempted = 0;
            int added = 0;
            int existing = 0;
            List<String> errors = new ArrayList<>();
            var executor = Executors.newFixedThreadPool(workers);
            long start = System.nanoTime();
            try {
                for (var future : executor.invokeAll(tasks)) {
                    WorkerResult result = future.get();
                    attempted += result.attempted();
                    added += result.added();
                    existing += result.existing();
                    if (result.error() != null) {
                        errors.add(result.error());
                    }
                }
            } finally {
                executor.shutdownNow();
            }
            double seconds = (System.nanoTime() - start) / 1_000_000_000.0;

            int successful = added + existing;
            System.out.printf("ZADD: attempted=%d successful=%d errors=%d not_attempted=%d%n",
                    attempted, successful, attempted - successful, operations - attempted);
            System.out.printf("ZADD: new_members=%d existing_member_writes=%d%n", added, existing);
            System.out.printf(Locale.ROOT, "Duration: %.3f s | Throughput: %.0f successful ops/s%n",
                    seconds, successful / seconds);
            printLatencies(latencies);
            errors.forEach(error -> System.out.println("Redis worker error: " + error));

            Map<String, String> after = snapshot(observer);
            System.out.println("\nRedis counters before -> after");
            before.forEach((name, value) -> System.out.printf("%s: %s -> %s%n", name, value, after.get(name)));
            long evicted = Long.parseLong(after.get("evicted_keys")) - Long.parseLong(before.get("evicted_keys"));
            System.out.println("evicted_keys delta: " + evicted);

            long actualPlayers = observer.zcard(key);
            long expectedPlayers = Math.min(players, operations);
            System.out.printf("%nLeaderboard size: %d / %d expected%n", actualPlayers, expectedPlayers);
            printTop(observer.zrevrangeWithScores(key, 0, top - 1L));
            checkRanking(observer);
            return errors.isEmpty() && actualPlayers == expectedPlayers ? 0 : 1;
        }
    }

    private static WorkerResult updateScores(
            HostAndPort address, String key, String[] members, long[] latencies, int worker, int workers, long seed) {
        int attempted = 0;
        int added = 0;
        int existing = 0;
        var random = new SplittableRandom(seed + worker);
        try (Jedis jedis = connect(address)) {
            for (long operation = worker; operation < latencies.length; operation += workers) {
                String member = members[(int) (operation % members.length)];
                int score = random.nextInt(10_001);
                long start = System.nanoTime();
                attempted++;
                long inserted = jedis.zadd(key, score, member);
                latencies[(int) operation] = Math.max(1, System.nanoTime() - start);
                added += (int) inserted;
                existing += 1 - (int) inserted;
            }
        } catch (JedisException e) {
            return new WorkerResult(attempted, added, existing, e.toString());
        }
        return new WorkerResult(attempted, added, existing, null);
    }

    private static void printLatencies(long[] latencies) {
        long[] samples = Arrays.stream(latencies).filter(nanos -> nanos > 0).sorted().toArray();
        if (samples.length > 0) {
            System.out.printf(Locale.ROOT, "ZADD latency: p50=%.3f ms | p95=%.3f ms | p99=%.3f ms%n",
                    percentile(samples, 0.50), percentile(samples, 0.95), percentile(samples, 0.99));
        }
    }

    private static double percentile(long[] samples, double quantile) {
        int index = (int) Math.ceil(samples.length * quantile) - 1;
        return samples[index] / 1_000_000.0;
    }

    private static Map<String, String> info(String report) {
        Map<String, String> values = new HashMap<>();
        for (String line : report.split("\\r?\\n")) {
            int separator = line.indexOf(':');
            if (separator > 0) {
                values.put(line.substring(0, separator), line.substring(separator + 1));
            }
        }
        return values;
    }

    private static Map<String, String> snapshot(Jedis jedis) {
        var values = new LinkedHashMap<String, String>();
        List<String> settings = List.of("appendonly", "appendfsync", "maxmemory", "maxmemory-policy");
        Map<String, String> config = jedis.configGet(settings.toArray(String[]::new));
        settings.forEach(name -> values.put(name, config.get(name)));
        values.put("used_memory", info(jedis.info("memory")).get("used_memory"));
        Map<String, String> persistence = info(jedis.info("persistence"));
        values.put("aof_enabled", persistence.get("aof_enabled"));
        values.put("aof_current_size", persistence.get("aof_current_size"));
        values.put("aof_last_write_status", persistence.get("aof_last_write_status"));
        Map<String, String> stats = info(jedis.info("stats"));
        values.put("total_commands_processed", stats.get("total_commands_processed"));
        values.put("evicted_keys", stats.get("evicted_keys"));
        return values;
    }

    private static void printTop(List<Tuple> ranking) {
        System.out.println("ZREVRANGE (score descending)");
        for (int i = 0; i < ranking.size(); i++) {
            Tuple row = ranking.get(i);
            System.out.printf(Locale.ROOT, "%2d  %-14s %.0f%n", i + 1, row.getElement(), row.getScore());
        }
    }

    private static void checkRanking(Jedis jedis) {
        String key = "ddia:leaderboard:check:" + UUID.randomUUID();
        jedis.zadd(key, Map.of("alice", 30.0, "bob", 45.0, "carol", 45.0));
        jedis.expire(key, 60);
        List<String> before = jedis.zrevrange(key, 0, -1);
        long added = jedis.zadd(key, 70, "alice");
        List<String> after = jedis.zrevrange(key, 0, -1);
        if (!before.equals(List.of("carol", "bob", "alice"))
                || !after.equals(List.of("alice", "carol", "bob"))
                || added != 0 || Double.compare(jedis.zscore(key, "alice"), 70.0) != 0) {
            throw new IllegalStateException("Leaderboard correctness check failed");
        }
        System.out.printf("%nTie at 45: %s%n", before);
        System.out.printf("ZADD alice 30 -> 70: %s (size=%d)%n", after, jedis.zcard(key));
        System.out.println("Ranking check passed");
    }

    private record WorkerResult(int attempted, int added, int existing, String error) {
    }
}
