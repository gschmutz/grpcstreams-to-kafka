package com.github.gschmutz.ingest.loadtest;

import java.util.BitSet;
import java.util.List;

/** What one stage measured. Latencies are microseconds, from the intended send time to the Ack. */
record StageResult(
        StageSpec spec,
        long sent,
        long okAcks,
        long errorAcks,
        long streamErrors,
        long unacked,
        long measuredAcks,
        double ackRatePerSecond,
        long p50Micros,
        long p99Micros,
        long p999Micros,
        long maxMicros,
        List<String> errorSamples,
        List<StreamLedger> ledgers) {

    /** The ids a stream got an OK Ack for, kept for the loss check after the run. */
    record StreamLedger(String idPrefix, long sent, BitSet okAcked) {
    }

    boolean passed(long p99LimitMicros) {
        boolean rateReached = spec.mode() == StageSpec.Mode.CLOSED
                || ackRatePerSecond >= 0.95 * spec.targetRate();
        return errorAcks == 0 && streamErrors == 0 && unacked == 0 && rateReached && p99Micros <= p99LimitMicros;
    }
}
