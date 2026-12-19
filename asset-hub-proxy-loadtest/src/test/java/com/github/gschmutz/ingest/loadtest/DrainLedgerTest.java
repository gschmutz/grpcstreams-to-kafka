package com.github.gschmutz.ingest.loadtest;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.ThreadLocalRandom;

import org.junit.jupiter.api.Test;

class DrainLedgerTest {

    private DrainLedger ledger() {
        var ledger = new DrainLedger("source", "atu-data");
        ledger.expect(0, 100, 103); // offsets 100..102
        ledger.expect(1, 0, 2); // offsets 0..1
        return ledger;
    }

    @Test
    void everythingStoredOnceIsClean() {
        var ledger = ledger();
        for (String id : new String[] { "0/100", "0/101", "0/102", "1/0", "1/1" }) {
            assertThat(ledger.record("source/atu-data/" + id)).isTrue();
        }
        var report = ledger.report();
        assertThat(report.expected()).isEqualTo(5);
        assertThat(report.distinctStored()).isEqualTo(5);
        assertThat(report.missing()).isZero();
        assertThat(report.duplicates()).isZero();
        assertThat(report.clean()).isTrue();
    }

    @Test
    void missingAndDuplicatedRecordsAreCounted() {
        var ledger = ledger();
        ledger.record("source/atu-data/0/100");
        ledger.record("source/atu-data/0/100"); // at-least-once: a duplicate delivery
        ledger.record("source/atu-data/1/1");
        var report = ledger.report();
        assertThat(report.distinctStored()).isEqualTo(2);
        assertThat(report.missing()).isEqualTo(3);
        assertThat(report.duplicates()).isEqualTo(1);
        assertThat(report.clean()).isFalse();
    }

    @Test
    void recordsOutsideTheRunOrFromOtherOriginsDoNotCount() {
        var ledger = ledger();
        assertThat(ledger.record("source/atu-data/0/99")).isTrue(); // older than this run
        assertThat(ledger.record("source/atu-data/0/103")).isTrue(); // newer than this run
        assertThat(ledger.record("source/atu-data/7/5")).isTrue(); // unknown partition
        assertThat(ledger.record("other/atu-data/0/100")).isFalse(); // another cluster
        assertThat(ledger.record("abc-123")).isFalse(); // a load client id
        assertThat(ledger.record(null)).isFalse();
        assertThat(ledger.report().unexpected()).isEqualTo(3);
        assertThat(ledger.report().distinctStored()).isZero();
    }

    @Test
    void generatedMessagesLookLikeTheSample() {
        String json = AtuDrainLoad.json("a1c3e602-ef3a-41a9-bf74-d5ffdf054ee4", ThreadLocalRandom.current());
        assertThat(json).startsWith("{\"assetUuid\":\"a1c3e602-ef3a-41a9-bf74-d5ffdf054ee4\",\"idx\":")
                .containsPattern("\"value\":\\d{1,2}\\.\\d{3},").contains("\"cfgId\":23").endsWith("}");
    }
}
