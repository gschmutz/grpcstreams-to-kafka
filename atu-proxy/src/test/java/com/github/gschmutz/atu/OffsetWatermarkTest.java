package com.github.gschmutz.atu;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class OffsetWatermarkTest {

    @Test
    void nothingToCommitBeforeAnythingWasRead() {
        assertThat(new OffsetWatermark().commitOffset()).isEqualTo(-1);
    }

    @Test
    void commitsPastEverythingOnceAllIsDone() {
        var watermark = new OffsetWatermark();
        watermark.opened(10);
        watermark.opened(11);
        watermark.done(10);
        watermark.done(11);
        assertThat(watermark.commitOffset()).isEqualTo(12);
    }

    @Test
    void anOpenRecordHoldsBackTheCommitEvenWhenLaterOnesAreDone() {
        var watermark = new OffsetWatermark();
        for (long offset = 5; offset < 10; offset++) {
            watermark.opened(offset);
        }
        watermark.done(6);
        watermark.done(7);
        watermark.done(9);
        assertThat(watermark.commitOffset()).isEqualTo(5); // 5 is still open
        watermark.done(5);
        assertThat(watermark.commitOffset()).isEqualTo(8); // 8 is the lowest open one
        watermark.done(8);
        assertThat(watermark.commitOffset()).isEqualTo(10);
        assertThat(watermark.openCount()).isZero();
    }

    @Test
    void completingTwiceOrUnknownOffsetsIsHarmless() {
        var watermark = new OffsetWatermark();
        watermark.opened(1);
        watermark.done(1);
        watermark.done(1);
        watermark.done(99);
        assertThat(watermark.commitOffset()).isEqualTo(2);
    }
}
