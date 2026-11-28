package ru.ddia.kafka.verify;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.LongStream;

final class VerificationReport {
    private static final int MAX_GAP_EXAMPLES = 8;

    private final Map<String, Sequences> users = new TreeMap<>();
    private final Set<UUID> deadLetterIds = new HashSet<>();
    private long sinkRows;
    private long deadLetterRecords;

    void observeSource(String userId, long seq) {
        var user = user(userId);
        user.sourceMax = Math.max(user.sourceMax, seq);
    }

    void observeSink(String userId, long seq) {
        user(userId).sink.add(seq);
        sinkRows++;
    }

    void observeDlt(UUID eventId, String userId, long seq) {
        deadLetterRecords++;
        if (deadLetterIds.add(eventId)) {
            user(userId).dlt.add(seq);
        }
    }

    Summary summarize() {
        var results = users.entrySet().stream()
            .map(entry -> entry.getValue().summarize(entry.getKey()))
            .toList();
        long missing = results.stream().mapToLong(UserResult::missing).reduce(0, Math::addExact);
        long inversions = results.stream().mapToLong(UserResult::inversions).reduce(0, Math::addExact);
        return new Summary(results, missing, inversions, sinkRows, deadLetterIds.size(), deadLetterRecords);
    }

    private Sequences user(String userId) {
        return users.computeIfAbsent(userId, ignored -> new Sequences());
    }

    private static long countInversions(long[] entries, long[] scratch, int start, int end) {
        if (end - start < 2) {
            return 0;
        }
        int mid = (start + end) >>> 1;
        long count = countInversions(entries, scratch, start, mid) + countInversions(entries, scratch, mid, end);
        int left = start;
        int right = mid;
        for (int i = start; i < end; i++) {
            if (right == end || (left < mid && entries[left] <= entries[right])) {
                scratch[i] = entries[left++];
            } else {
                scratch[i] = entries[right++];
                count += mid - left;
            }
        }
        System.arraycopy(scratch, start, entries, start, end - start);
        return count;
    }

    private static final class Sequences {
        private final List<Long> sink = new ArrayList<>();
        private final List<Long> dlt = new ArrayList<>();
        private long sourceMax;

        UserResult summarize(String userId) {
            long[] union = LongStream.concat(sink.stream().mapToLong(Long::longValue),
                dlt.stream().mapToLong(Long::longValue)).toArray();
            Arrays.sort(union);
            long maxSeq = union.length == 0 ? sourceMax : Math.max(sourceMax, union[union.length - 1]);

            var examples = new ArrayList<String>();
            long previous = 0;
            long missing = 0;
            for (long seq : union) {
                if (seq - previous > 1) {
                    missing += seq - previous - 1;
                    addGap(examples, previous + 1, seq - 1);
                }
                previous = seq;
            }
            if (previous < maxSeq) {
                missing += maxSeq - previous;
                addGap(examples, previous + 1, maxSeq);
            }

            long[] written = sink.stream().mapToLong(Long::longValue).toArray();
            long inversions = countInversions(written, new long[written.length], 0, written.length);
            return new UserResult(userId, maxSeq, missing, List.copyOf(examples), inversions);
        }

        private static void addGap(List<String> examples, long from, long to) {
            if (examples.size() < MAX_GAP_EXAMPLES) {
                examples.add(from == to ? Long.toString(from) : from + "–" + to);
            }
        }
    }

    record UserResult(String userId, long maxSeq, long missing, List<String> gapExamples, long inversions) {}

    record Summary(List<UserResult> users, long missing, long inversions, long sinkRows,
                   long dltEvents, long deadLetterRecords) {}
}
