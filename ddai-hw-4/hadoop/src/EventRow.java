import java.math.BigDecimal;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.regex.Pattern;

record EventRow(String type, long cents) {
    private static final Pattern TYPE = Pattern.compile("[a-z][a-z0-9_]*");
    private static final Pattern AMOUNT = Pattern.compile("-?[0-9]{1,10}\\.[0-9]{2}");

    static EventRow parse(String line) {
        String[] fields = line.split(",", -1);
        if (fields.length != 5 || Long.parseLong(fields[0]) <= 0 || Long.parseLong(fields[1]) <= 0
                || !TYPE.matcher(fields[2]).matches() || !AMOUNT.matcher(fields[4]).matches()) {
            throw new IllegalArgumentException("Malformed event");
        }
        try {
            Instant.parse(fields[3]);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("Invalid produced_at", e);
        }
        return new EventRow(fields[2], new BigDecimal(fields[4]).unscaledValue().longValueExact());
    }
}
