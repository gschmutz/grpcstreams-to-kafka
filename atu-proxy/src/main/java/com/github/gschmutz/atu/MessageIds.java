package com.github.gschmutz.atu;

/** Message ids derived from the source coordinates, so a re-read record carries the same id (ADR 0006). */
final class MessageIds {

    private MessageIds() {
    }

    static String of(String cluster, String topic, int partition, long offset) {
        return cluster + "/" + topic + "/" + partition + "/" + offset;
    }

    /** The source offset at the end of an id made by {@link #of}. */
    static long offsetOf(String messageId) {
        return Long.parseLong(messageId.substring(messageId.lastIndexOf('/') + 1));
    }
}
