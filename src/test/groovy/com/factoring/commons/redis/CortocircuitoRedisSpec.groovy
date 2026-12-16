package com.factoring.commons.redis

import spock.lang.Specification

import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class CortocircuitoRedisSpec extends Specification {

    RelojMutable reloj = new RelojMutable()

    CortocircuitoRedis cortocircuito(long timeoutMs = 2000, int fallos = 3) {
        new CortocircuitoRedis("prueba", Duration.ofMillis(timeoutMs), fallos, Duration.ofSeconds(10), Duration.ofSeconds(5), reloj)
    }

    def "devuelve el resultado de la operación, también null"() {
        given:
        def c = cortocircuito()

        expect:
        c.ejecutar { "valor" } == "valor"
        c.ejecutar { null } == null
        c.estado() == CortocircuitoRedis.Estado.CERRADO
        !c.estaAbierto()

        cleanup:
        c.close()
    }

    def "un error de Redis sale como RedisNoDisponibleException con su causa"() {
        given:
        def c = cortocircuito()

        when:
        c.ejecutar { throw new IllegalStateException("caído") }

        then:
        def e = thrown(RedisNoDisponibleException)
        e.cause instanceof IllegalStateException
        c.fallosTotales() == 1

        cleanup:
        c.close()
    }

    def "una operación que no termina a tiempo falla en el timeout, no cuando Redis responde"() {
        given:
        def c = cortocircuito(100)
        def suelta = new CountDownLatch(1)

        when:
        long inicio = System.nanoTime()
        c.ejecutar { suelta.await(10, TimeUnit.SECONDS); "tarde" }

        then:
        def e = thrown(RedisNoDisponibleException)
        e.message.contains("100 ms")
        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - inicio) < 2000

        cleanup:
        suelta.countDown()
        c.close()
    }

    def "con N fallos en la ventana se abre y deja de llamar a Redis"() {
        given:
        def c = cortocircuito(2000, 3)
        def llamadas = new AtomicInteger()

        when:
        3.times {
            try {
                c.ejecutar { llamadas.incrementAndGet(); throw new IllegalStateException() }
            } catch (RedisNoDisponibleException ignored) {
            }
        }
        c.ejecutar { llamadas.incrementAndGet(); "no llega" }

        then:
        def e = thrown(RedisNoDisponibleException)
        e.message.contains("abierto")
        llamadas.get() == 3
        c.estaAbierto()
        c.aperturas() == 1

        cleanup:
        c.close()
    }

    def "los fallos fuera de la ventana no cuentan"() {
        given:
        def c = cortocircuito(2000, 3)

        when:
        2.times { fallar(c) }
        reloj.avanzar(11_000)
        2.times { fallar(c) }

        then:
        c.estado() == CortocircuitoRedis.Estado.CERRADO

        cleanup:
        c.close()
    }

    def "un éxito limpia los fallos acumulados"() {
        given:
        def c = cortocircuito(2000, 3)

        when:
        2.times { fallar(c) }
        c.ejecutar { "ok" }
        2.times { fallar(c) }

        then:
        c.estado() == CortocircuitoRedis.Estado.CERRADO

        cleanup:
        c.close()
    }

    def "pasada la pausa deja pasar una prueba: si sale bien se cierra"() {
        given:
        def c = cortocircuito(2000, 1)
        fallar(c)

        when:
        reloj.avanzar(4_999)
        fallar(c)

        then: "todavía abierto: no lo intentó"
        c.estado() == CortocircuitoRedis.Estado.ABIERTO

        when:
        reloj.avanzar(1)
        def r = c.ejecutar { "volvió" }

        then:
        r == "volvió"
        c.estado() == CortocircuitoRedis.Estado.CERRADO

        cleanup:
        c.close()
    }

    def "si la prueba falla vuelve a abrirse otra pausa"() {
        given:
        def c = cortocircuito(2000, 1)
        fallar(c)
        reloj.avanzar(5_000)

        when:
        fallar(c)

        then:
        c.estado() == CortocircuitoRedis.Estado.ABIERTO
        c.aperturas() == 2

        when: "dentro de la nueva pausa no intenta"
        reloj.avanzar(4_000)
        def llamadas = new AtomicInteger()
        try {
            c.ejecutar { llamadas.incrementAndGet() }
        } catch (RedisNoDisponibleException ignored) {
        }

        then:
        llamadas.get() == 0

        cleanup:
        c.close()
    }

    def "sin hilos libres cuenta como fallo"() {
        given:
        def c = cortocircuito(50, 1000)
        def suelta = new CountDownLatch(1)

        when: "4 hilos ocupados por operaciones que no atienden la interrupción y 64 en cola: las siguientes se rechazan"
        int rechazadas = 0
        80.times {
            try {
                c.ejecutar { sinAtenderInterrupcion(suelta) }
            } catch (RedisNoDisponibleException e) {
                if (e.message.contains("sin hilos")) {
                    rechazadas++
                }
            }
        }

        then:
        rechazadas > 0

        cleanup:
        suelta.countDown()
        c.close()
    }

    def "un hilo interrumpido mientras espera sale con RedisNoDisponibleException y conserva la interrupción"() {
        given:
        def c = cortocircuito(5000)
        def suelta = new CountDownLatch(1)
        Throwable error = null
        boolean interrumpido = false
        def hilo = Thread.start {
            try {
                c.ejecutar { suelta.await(10, TimeUnit.SECONDS) }
            } catch (Throwable t) {
                error = t
                interrumpido = Thread.currentThread().isInterrupted()
            }
        }

        when:
        Thread.sleep(200)
        hilo.interrupt()
        hilo.join(5000)

        then:
        error instanceof RedisNoDisponibleException
        interrumpido

        cleanup:
        suelta.countDown()
        c.close()
    }

    def "los parámetros inválidos se rechazan al construir"() {
        when:
        new CortocircuitoRedis("x", Duration.ofMillis(timeout), fallos, Duration.ofSeconds(1), Duration.ofSeconds(1), reloj)

        then:
        thrown(IllegalArgumentException)

        where:
        timeout | fallos
        0       | 1
        -1      | 1
        100     | 0
    }

    def "el constructor corto usa 100 ms, 5 fallos, 10 s y 5 s"() {
        given:
        def c = new CortocircuitoRedis("corto")

        expect:
        c.ejecutar { 1 } == 1
        CortocircuitoRedis.TIMEOUT_POR_DEFECTO == Duration.ofMillis(100)

        cleanup:
        c.close()
    }

    /** Como una llamada bloqueante que no atiende la interrupción: el hilo sigue ocupado tras el timeout. */
    private static void sinAtenderInterrupcion(CountDownLatch suelta) {
        long fin = System.currentTimeMillis() + 10_000
        while (suelta.count > 0 && System.currentTimeMillis() < fin) {
            try {
                suelta.await(10, TimeUnit.MILLISECONDS)
            } catch (InterruptedException ignored) {
            }
        }
    }

    private static void fallar(CortocircuitoRedis c) {
        try {
            c.ejecutar { throw new IllegalStateException("caído") }
        } catch (RedisNoDisponibleException ignored) {
        }
    }
}
