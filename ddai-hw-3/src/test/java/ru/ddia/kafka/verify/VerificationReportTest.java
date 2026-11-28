package ru.ddia.kafka.verify;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class VerificationReportTest {
    private static final UUID DEAD_LETTER_EVENT = UUID.fromString("2f4d0da4-a4b0-47fb-a77f-e5d87f785069");

    @Test
    void mergesSinkAndDltBySequenceAndDeduplicatesDltByEventId() {
        var report = new VerificationReport();
        report.observeSource("a", 3);
        report.observeSink("a", 1);
        report.observeSink("a", 3);
        report.observeDlt(DEAD_LETTER_EVENT, "a", 2);
        report.observeDlt(DEAD_LETTER_EVENT, "a", 2);

        var result = report.summarize();

        assertEquals(new VerificationReport.UserResult("a", 3, 0, List.of(), 0), result.users().getFirst());
        assertEquals(1, result.dltEvents());
        assertEquals(2, result.deadLetterRecords());
    }

    @Test
    void includesMissingInitialInteriorAndTrailingSequencesAndAnEntireMissingUser() {
        var report = new VerificationReport();
        report.observeSource("a", 7);
        report.observeSource("b", 2);
        report.observeSink("a", 2);
        report.observeSink("a", 5);

        var result = report.summarize();

        assertEquals(List.of("1", "3–4", "6–7"), result.users().get(0).gapExamples());
        assertEquals(5, result.users().get(0).missing());
        assertEquals(2, result.users().get(1).missing());
        assertEquals(7, result.missing());
    }

    @Test
    void countsStrictInversionPairsInSinkOrderAndIgnoresDltOrder() {
        var report = new VerificationReport();
        report.observeSink("a", 4);
        report.observeSink("a", 2);
        report.observeSink("a", 2);
        report.observeSink("a", 1);
        report.observeDlt(DEAD_LETTER_EVENT, "a", 3);
        report.observeSink("b", 1);

        var result = report.summarize();

        assertEquals(0, result.missing());
        assertEquals(5, result.inversions());
        assertEquals(5, result.users().getFirst().inversions());
    }
}
