package com.github.gschmutz.ingest.loadtest;

import java.time.Duration;

/** One stage of a run: closed loop (as fast as the in-flight window allows) or open loop at a fixed rate. */
record StageSpec(int number, Mode mode, int targetRate, Duration warmup, Duration measure) {

    enum Mode { CLOSED, OPEN }
}
