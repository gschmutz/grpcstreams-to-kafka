package com.github.gschmutz.ingest.loadtest;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Writes one JSON file per run and prints the console summary. No JSON library: the shape is small and fixed. */
final class ResultWriter {

    private ResultWriter() {
    }

    static Path write(Path dir, String runId, Map<String, Object> config, List<StageResult> stages,
            long p99LimitMicros, Integer sustainableRate, LossCheck.Report loss) throws IOException {
        Files.createDirectories(dir);
        Path file = dir.resolve("run-" + Instant.now().toString().replace(':', '-') + "-" + runId + ".json");
        var out = new StringBuilder("{\n");
        out.append("  \"runId\": ").append(str(runId)).append(",\n");
        out.append("  \"finishedAt\": ").append(str(Instant.now().toString())).append(",\n");
        out.append("  \"environment\": ").append(object(environment())).append(",\n");
        out.append("  \"config\": ").append(object(config)).append(",\n");
        out.append("  \"p99LimitMicros\": ").append(p99LimitMicros).append(",\n");
        out.append("  \"sustainableRatePerSecond\": ").append(sustainableRate == null ? "null" : sustainableRate)
                .append(",\n  \"stages\": [\n");
        for (int i = 0; i < stages.size(); i++) {
            out.append("    ").append(stage(stages.get(i), p99LimitMicros));
            out.append(i < stages.size() - 1 ? ",\n" : "\n");
        }
        out.append("  ],\n  \"lossCheck\": ");
        if (loss == null) {
            out.append("null");
        } else {
            out.append("{\"ackedOk\": ").append(loss.ackedOk()).append(", \"storedForRun\": ")
                    .append(loss.storedForRun()).append(", \"ackedButMissing\": ").append(loss.ackedButMissing())
                    .append(", \"duplicated\": ").append(loss.duplicated()).append(", \"storedButNotAcked\": ")
                    .append(loss.storedButNotAcked()).append(", \"clean\": ").append(loss.clean()).append("}");
        }
        out.append("\n}\n");
        Files.writeString(file, out.toString());
        return file;
    }

    private static String stage(StageResult r, long limit) {
        return "{\"stage\": " + r.spec().number() + ", \"mode\": " + str(r.spec().mode().name())
                + ", \"targetRatePerSecond\": " + r.spec().targetRate()
                + ", \"warmupSeconds\": " + r.spec().warmup().toSeconds()
                + ", \"measureSeconds\": " + r.spec().measure().toSeconds()
                + ", \"sent\": " + r.sent() + ", \"okAcks\": " + r.okAcks() + ", \"errorAcks\": " + r.errorAcks()
                + ", \"streamErrors\": " + r.streamErrors() + ", \"unacked\": " + r.unacked()
                + ", \"measuredAcks\": " + r.measuredAcks()
                + ", \"ackRatePerSecond\": " + Math.round(r.ackRatePerSecond())
                + ", \"p50Micros\": " + r.p50Micros() + ", \"p99Micros\": " + r.p99Micros()
                + ", \"p999Micros\": " + r.p999Micros() + ", \"maxMicros\": " + r.maxMicros()
                + ", \"errorSamples\": " + array(r.errorSamples())
                + ", \"passed\": " + r.passed(limit) + "}";
    }

    private static Map<String, Object> environment() {
        var rt = Runtime.getRuntime();
        return Map.of(
                "os", System.getProperty("os.name") + " " + System.getProperty("os.arch"),
                "java", System.getProperty("java.version"),
                "cpuCores", rt.availableProcessors(),
                "clientMaxHeapMb", rt.maxMemory() / (1024 * 1024));
    }

    static String console(StageResult r, long limit) {
        return String.format("stage %d %-6s target=%-8s ack=%,9d/s sent=%,d ok=%,d err=%,d unacked=%,d  p50=%s p99=%s p99.9=%s max=%s  %s",
                r.spec().number(), r.spec().mode().name().toLowerCase(),
                r.spec().mode() == StageSpec.Mode.OPEN ? r.spec().targetRate() + "/s" : "max",
                Math.round(r.ackRatePerSecond()), r.sent(), r.okAcks(), r.errorAcks() + r.streamErrors(), r.unacked(),
                ms(r.p50Micros()), ms(r.p99Micros()), ms(r.p999Micros()), ms(r.maxMicros()),
                r.spec().mode() == StageSpec.Mode.CLOSED ? "(ceiling)" : r.passed(limit) ? "PASS" : "FAIL");
    }

    private static String ms(long micros) {
        return String.format("%.1fms", micros / 1000.0);
    }

    private static String object(Map<String, Object> map) {
        var out = new StringBuilder("{");
        var keys = map.keySet().stream().sorted().toList();
        for (int i = 0; i < keys.size(); i++) {
            Object v = map.get(keys.get(i));
            out.append(str(keys.get(i))).append(": ")
                    .append(v instanceof Number || v instanceof Boolean ? v.toString() : str(String.valueOf(v)));
            if (i < keys.size() - 1) {
                out.append(", ");
            }
        }
        return out.append("}").toString();
    }

    private static String array(List<String> values) {
        return "[" + String.join(", ", values.stream().map(ResultWriter::str).toList()) + "]";
    }

    private static String str(String s) {
        return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\"";
    }
}
