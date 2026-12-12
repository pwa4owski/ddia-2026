import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.SplittableRandom;

public class GenerateEvents {
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    private static final String[] TYPES = {"view", "click", "add_to_cart", "purchase", "refund"};

    public static void main(String[] args) throws Exception {
        if (args.length != 4) {
            throw new IllegalArgumentException("Usage: GenerateEvents <file> <min-bytes> <seed> <malformed-every>");
        }
        Path output = Path.of(args[0]);
        long minBytes = Long.parseLong(args[1]);
        var random = new SplittableRandom(Long.parseLong(args[2]));
        long malformedEvery = Long.parseLong(args[3]);
        if (minBytes <= 0 || malformedEvery < 2) {
            throw new IllegalArgumentException("min-bytes must be positive and malformed-every must be at least 2");
        }

        long bytes = 0;
        long rows = 0;
        try (var writer = Files.newBufferedWriter(output, StandardCharsets.US_ASCII, StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE)) {
            while (bytes < minBytes) {
                rows++;
                String line = rows % malformedEvery == 0 ? "malformed,row" : event(rows, random);
                writer.write(line);
                writer.write('\n');
                bytes += line.length() + 1L;
            }
        }
        System.out.printf("bytes=%d rows=%d malformed=%d%n", bytes, rows, rows / malformedEvery);
    }

    private static String event(long id, SplittableRandom random) {
        int userId = random.nextInt(1, 100_001);
        String type = TYPES[random.nextInt(TYPES.length)];
        Instant time = START.plusSeconds(random.nextLong(90 * 86_400L));
        long cents = switch (type) {
            case "purchase" -> random.nextLong(1, 100_001);
            case "refund" -> -random.nextLong(1, 100_001);
            default -> 0;
        };
        return id + "," + userId + "," + type + "," + time + "," + BigDecimal.valueOf(cents, 2).toPlainString();
    }
}
