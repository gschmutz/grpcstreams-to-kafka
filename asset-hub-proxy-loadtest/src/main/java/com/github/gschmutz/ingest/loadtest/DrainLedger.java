package com.github.gschmutz.ingest.loadtest;

import java.util.BitSet;
import java.util.Map;
import java.util.TreeMap;

/**
 * Remembers which source records of a drain test reached the target topic. A target record counts when its
 * message id is {@code <cluster>/<topic>/<partition>/<offset>} of a source record in the range the test wrote.
 * Not thread-safe.
 */
final class DrainLedger {

    record Report(long expected, long distinctStored, long missing, long duplicates, long unexpected) {
        boolean clean() {
            return missing == 0;
        }
    }

    private final String prefix;
    private final Map<Integer, Long> begin = new TreeMap<>();
    private final Map<Integer, Long> end = new TreeMap<>();
    private final Map<Integer, BitSet> seen = new TreeMap<>();
    private long expected;
    private long distinct;
    private long duplicates;
    private long unexpected;

    DrainLedger(String cluster, String sourceTopic) {
        this.prefix = cluster + "/" + sourceTopic + "/";
    }

    /** The offsets [begin, end) of a source partition the test wrote. */
    void expect(int partition, long begin, long end) {
        this.begin.put(partition, begin);
        this.end.put(partition, end);
        this.expected += end - begin;
    }

    /** @return false when the id does not belong to this test at all (another cluster, topic or format). */
    boolean record(String messageId) {
        if (messageId == null || !messageId.startsWith(prefix)) {
            return false;
        }
        String[] parts = messageId.substring(prefix.length()).split("/");
        if (parts.length != 2) {
            return false;
        }
        int partition;
        long offset;
        try {
            partition = Integer.parseInt(parts[0]);
            offset = Long.parseLong(parts[1]);
        } catch (NumberFormatException e) {
            return false;
        }
        Long from = begin.get(partition);
        if (from == null || offset < from || offset >= end.get(partition)) {
            unexpected++;
            return true;
        }
        BitSet bits = seen.computeIfAbsent(partition, k -> new BitSet());
        int index = (int) (offset - from);
        if (bits.get(index)) {
            duplicates++;
        } else {
            bits.set(index);
            distinct++;
        }
        return true;
    }

    Report report() {
        return new Report(expected, distinct, expected - distinct, duplicates, unexpected);
    }
}
