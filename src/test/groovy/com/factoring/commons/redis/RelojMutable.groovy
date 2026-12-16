package com.factoring.commons.redis

import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset

/** Reloj de prueba que solo avanza cuando el test lo pide. */
class RelojMutable extends Clock {

    long ms

    RelojMutable(long ms = 1_765_000_000_000L) {
        this.ms = ms
    }

    void avanzar(long delta) {
        ms += delta
    }

    @Override
    ZoneId getZone() {
        ZoneOffset.UTC
    }

    @Override
    Clock withZone(ZoneId zona) {
        this
    }

    @Override
    Instant instant() {
        Instant.ofEpochMilli(ms)
    }

    @Override
    long millis() {
        ms
    }
}
