package com.github.gschmutz.atu;

import java.time.Duration;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("atu")
public record AtuProxyProperties(
        @DefaultValue Source source,
        @DefaultValue Target target,
        @DefaultValue DeadLetter deadLetter,
        /** How often the acked watermark of every partition is committed to the source cluster. */
        @DefaultValue("1s") Duration commitInterval,
        /** How long a rebalance or shutdown waits for outstanding Acks of the affected partitions. */
        @DefaultValue("10s") Duration drainTimeout,
        /** Health is DOWN when records are un-acked and nothing was acked or dead-lettered for this long. */
        @DefaultValue("2m") Duration stallThreshold) {

    public record Source(
            /** Name of the source cluster; part of every message id (ADR 0006). */
            @DefaultValue("source") String clusterName,
            @DefaultValue("localhost:9092") String bootstrapServers,
            @DefaultValue("atu-data") String topic,
            @DefaultValue("atu-proxy") String groupId,
            /** Pass-through consumer settings (for example SASL or SSL for the real source cluster). */
            Map<String, String> consumer) {

        public Source {
            consumer = consumer == null ? Map.of() : Map.copyOf(consumer);
        }
    }

    public record Target(
            /** Address of the Asset Hub Proxy gRPC server. */
            @DefaultValue("localhost:9090") String address,
            /** Per-stream bound on un-acked records (the partition is paused when it is reached). */
            @DefaultValue("1000") int maxInFlight,
            @DefaultValue("100ms") Duration backoffInitial,
            @DefaultValue("30s") Duration backoffMax) {
    }

    public record DeadLetter(
            /** The Asset Hub cluster, not necessarily the source cluster. */
            @DefaultValue("localhost:9092") String bootstrapServers,
            @DefaultValue("atu-data.dlq") String topic,
            Map<String, String> producer) {

        public DeadLetter {
            producer = producer == null ? Map.of() : Map.copyOf(producer);
        }
    }
}
