package com.github.gschmutz.atu;

import java.util.TreeSet;

/**
 * Tracks which offsets of one source partition are still open (sent, not yet acked or dead-lettered) and gives the
 * offset that is safe to commit: everything below it is done. Not thread-safe; the caller synchronizes.
 */
final class OffsetWatermark {

    private final TreeSet<Long> open = new TreeSet<>();
    private long next = -1;

    void opened(long offset) {
        open.add(offset);
        next = Math.max(next, offset + 1);
    }

    void done(long offset) {
        open.remove(offset);
    }

    int openCount() {
        return open.size();
    }

    /** The offset to commit (the next one to read after a restart), or -1 when nothing was tracked yet. */
    long commitOffset() {
        if (next < 0) {
            return -1;
        }
        return open.isEmpty() ? next : open.first();
    }
}
