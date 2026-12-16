package com.factoring.commons.redis;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Locale;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import lombok.extern.slf4j.Slf4j;

/**
 * Acota cada operación de Redis a un tiempo máximo (100 ms por defecto, J-21) y deja de intentarlo un rato después
 * de varios fallos seguidos, para que una petición nunca espere el timeout de comando de Lettuce (60 s por defecto,
 * que ningún servicio cambia).
 *
 * <ul>
 *   <li><b>Cerrado:</b> cada operación corre en un hilo propio y se espera como mucho {@code timeout}. Un error, un
 *       timeout o un hilo no disponible cuentan como fallo.</li>
 *   <li><b>Abierto:</b> con {@code fallosParaAbrir} fallos dentro de {@code ventana}, las operaciones fallan sin
 *       tocar Redis durante {@code pausa}. Se registra la alerta {@code [<NOMBRE>-REDIS-CAIDO]} al pasar de cerrado a abierto.</li>
 *   <li><b>Medio abierto:</b> pasada la pausa deja pasar UNA operación de prueba; si sale bien se cierra, si no vuelve
 *       a abrirse otra pausa.</li>
 * </ul>
 *
 * <p>La operación que vence su tiempo sigue en su hilo hasta que Lettuce la termine: por eso el grupo de hilos es
 * pequeño y su cola acotada, y una cola llena también cuenta como fallo (y termina abriendo el cortocircuito).</p>
 */
@Slf4j
public final class CortocircuitoRedis implements AutoCloseable {

    /** Tiempo máximo por operación por defecto (J-21). */
    public static final Duration TIMEOUT_POR_DEFECTO = Duration.ofMillis(100);

    /** Fallos dentro de la ventana que abren el cortocircuito, por defecto. */
    public static final int FALLOS_PARA_ABRIR_POR_DEFECTO = 5;

    /** Ventana en la que se cuentan los fallos, por defecto. */
    public static final Duration VENTANA_POR_DEFECTO = Duration.ofSeconds(10);

    /** Tiempo abierto antes de la operación de prueba, por defecto. */
    public static final Duration PAUSA_POR_DEFECTO = Duration.ofSeconds(5);

    private static final int HILOS = 4;
    private static final int COLA = 64;

    /** Estado del cortocircuito. */
    public enum Estado {
        /** Opera normalmente. */
        CERRADO,
        /** No intenta Redis hasta que pase la pausa. */
        ABIERTO,
        /** Hay una operación de prueba en curso. */
        MEDIO_ABIERTO
    }

    private final String nombre;
    private final long timeoutMs;
    private final int fallosParaAbrir;
    private final long ventanaMs;
    private final long pausaMs;
    private final Clock reloj;
    private final ThreadPoolExecutor hilos;
    private final Deque<Long> fallos = new ArrayDeque<>();
    private final AtomicLong aperturas = new AtomicLong();
    private final AtomicLong fallosTotales = new AtomicLong();
    private Estado estado = Estado.CERRADO;
    private long abiertoHastaMs;

    /**
     * Cortocircuito con los valores por defecto (100 ms, 5 fallos en 10 s, 5 s abierto).
     *
     * @param nombre nombre corto para los logs y los hilos (p. ej. {@code revocacion}, {@code rate-limit})
     */
    public CortocircuitoRedis(final String nombre) {
        this(nombre, TIMEOUT_POR_DEFECTO, FALLOS_PARA_ABRIR_POR_DEFECTO, VENTANA_POR_DEFECTO, PAUSA_POR_DEFECTO,
                Clock.systemUTC());
    }

    /**
     * @param nombre          nombre corto para los logs y los hilos
     * @param timeout         tiempo máximo por operación
     * @param fallosParaAbrir fallos dentro de la ventana que lo abren (1 o más)
     * @param ventana         ventana en la que se cuentan los fallos
     * @param pausa           tiempo abierto antes de la operación de prueba
     * @param reloj           reloj de la ventana y la pausa
     */
    public CortocircuitoRedis(final String nombre, final Duration timeout, final int fallosParaAbrir,
            final Duration ventana, final Duration pausa, final Clock reloj) {
        if (fallosParaAbrir < 1 || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("cortocircuito " + nombre + ": timeout y fallosParaAbrir tienen que ser positivos");
        }
        this.nombre = nombre;
        this.timeoutMs = timeout.toMillis();
        this.fallosParaAbrir = fallosParaAbrir;
        this.ventanaMs = ventana.toMillis();
        this.pausaMs = pausa.toMillis();
        this.reloj = reloj;
        final AtomicInteger contador = new AtomicInteger();
        this.hilos = new ThreadPoolExecutor(HILOS, HILOS, 1, TimeUnit.MINUTES, new LinkedBlockingQueue<>(COLA), tarea -> {
            final Thread hilo = new Thread(tarea, "redis-" + nombre + "-" + contador.incrementAndGet());
            hilo.setDaemon(true);
            return hilo;
        });
        this.hilos.allowCoreThreadTimeOut(true);
    }

    /**
     * Ejecuta una operación de Redis acotada en el tiempo.
     *
     * @param operacion operación (p. ej. {@code () -> redis.opsForValue().get(clave)})
     * @param <T>       tipo del resultado
     * @return el resultado de la operación (puede ser {@code null} si Redis lo devuelve así)
     * @throws RedisNoDisponibleException si el cortocircuito está abierto, si la operación falla o si no termina a tiempo
     */
    public <T> T ejecutar(final Supplier<T> operacion) {
        if (!permitir()) {
            throw new RedisNoDisponibleException("cortocircuito " + nombre + " abierto");
        }
        final Future<T> futuro;
        try {
            futuro = hilos.submit(operacion::get);
        } catch (RejectedExecutionException e) {
            registrarFallo();
            throw new RedisNoDisponibleException("cortocircuito " + nombre + ": sin hilos libres", e);
        }
        try {
            final T resultado = futuro.get(timeoutMs, TimeUnit.MILLISECONDS);
            registrarExito();
            return resultado;
        } catch (TimeoutException e) {
            futuro.cancel(true);
            registrarFallo();
            throw new RedisNoDisponibleException("Redis no respondió en " + timeoutMs + " ms", e);
        } catch (ExecutionException e) {
            registrarFallo();
            throw new RedisNoDisponibleException("Redis falló: " + e.getCause().getClass().getSimpleName(), e.getCause());
        } catch (InterruptedException e) {
            futuro.cancel(true);
            Thread.currentThread().interrupt();
            throw new RedisNoDisponibleException("interrumpido esperando a Redis", e);
        }
    }

    /**
     * @return el estado actual (pasada la pausa sigue informando {@link Estado#ABIERTO} hasta la operación de prueba)
     */
    public synchronized Estado estado() {
        return estado;
    }

    /**
     * @return {@code true} si está abierto o medio abierto
     */
    public boolean estaAbierto() {
        return estado() != Estado.CERRADO;
    }

    /**
     * @return veces que se abrió desde que existe
     */
    public long aperturas() {
        return aperturas.get();
    }

    /**
     * @return operaciones fallidas (error, timeout o sin hilos) desde que existe
     */
    public long fallosTotales() {
        return fallosTotales.get();
    }

    private synchronized boolean permitir() {
        if (estado == Estado.CERRADO) {
            return true;
        }
        if (estado == Estado.ABIERTO && reloj.millis() >= abiertoHastaMs) {
            estado = Estado.MEDIO_ABIERTO;
            return true;
        }
        return false;
    }

    private synchronized void registrarExito() {
        if (estado != Estado.CERRADO) {
            log.info("[{}-REDIS] Redis respondió otra vez: cortocircuito cerrado", nombre.toUpperCase(Locale.ROOT));
        }
        estado = Estado.CERRADO;
        fallos.clear();
    }

    private synchronized void registrarFallo() {
        fallosTotales.incrementAndGet();
        final long ahora = reloj.millis();
        if (estado == Estado.MEDIO_ABIERTO) {
            abrir(ahora);
            return;
        }
        fallos.addLast(ahora);
        while (!fallos.isEmpty() && fallos.peekFirst() < ahora - ventanaMs) {
            fallos.removeFirst();
        }
        if (estado == Estado.CERRADO && fallos.size() >= fallosParaAbrir) {
            abrir(ahora);
            log.error("[{}-REDIS-CAIDO] {} fallos de Redis en {} ms: cortocircuito abierto {} ms",
                    nombre.toUpperCase(Locale.ROOT), fallosParaAbrir, ventanaMs, pausaMs);
        }
    }

    private void abrir(final long ahora) {
        estado = Estado.ABIERTO;
        abiertoHastaMs = ahora + pausaMs;
        fallos.clear();
        aperturas.incrementAndGet();
    }

    @Override
    public void close() {
        hilos.shutdownNow();
    }
}
