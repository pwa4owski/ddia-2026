import java.nio.file.Files;
import java.nio.file.Path;

public class EventsCheck {
    public static void main(String[] args) throws Exception {
        Path first = Path.of(args[0], "first.csv");
        Path second = Path.of(args[0], "second.csv");
        GenerateEvents.main(new String[]{first.toString(), "4096", "42", "10"});
        GenerateEvents.main(new String[]{second.toString(), "4096", "42", "10"});
        check(Files.size(first) >= 4096, "dataset is too short");
        check(Files.mismatch(first, second) == -1, "same seed produced different files");

        var lines = Files.readAllLines(first);
        check(lines.size() >= 10, "fixture did not reach a malformed record");
        for (int i = 0; i < lines.size(); i++) {
            if ((i + 1) % 10 == 0) {
                expectMalformed(lines.get(i));
            } else {
                EventRow.parse(lines.get(i));
            }
        }

        EventRow purchase = EventRow.parse("1,2,purchase,2026-01-01T00:00:00Z,10.05");
        check(purchase.type().equals("purchase") && purchase.cents() == 1005, "invalid type or cents");
        check(EventRow.parse("2,2,refund,2026-01-01T00:00:00Z,-0.01").cents() == -1, "invalid negative cents");
        expectMalformed("3,2,purchase,2026-01-01T00:00:00Z,0.001");
        expectMalformed("3,2,purchase,2026-02-30T00:00:00Z,1.00");
        expectMalformed("3,-1,purchase,2026-01-01T00:00:00Z,1.00");
        expectMalformed("3,2,,2026-01-01T00:00:00Z,1.00");
        System.out.println("Generator and CSV checks passed");
    }

    private static void expectMalformed(String line) {
        try {
            EventRow.parse(line);
        } catch (IllegalArgumentException e) {
            return;
        }
        throw new AssertionError("Malformed row was accepted: " + line);
    }

    private static void check(boolean passed, String message) {
        if (!passed) {
            throw new AssertionError(message);
        }
    }
}
