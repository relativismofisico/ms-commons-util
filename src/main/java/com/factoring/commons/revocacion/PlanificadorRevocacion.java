package com.factoring.commons.revocacion;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.SmartLifecycle;

/**
 * Carga inicial al arrancar y reconciliación periódica ({@code revocacion.reconciliacion}, ~60 s) de la copia local
 * con el índice de Redis (o el respaldo), en un hilo propio. La reconciliación cubre un evento perdido y una caída de
 * Kafka; la purga de la copia local va con ella.
 */
@Slf4j
public class PlanificadorRevocacion implements SmartLifecycle {

    private static final long ESPERA_CIERRE_S = 5;

    private final RevocacionSesiones revocacion;
    private final Duration intervalo;
    private ScheduledExecutorService ejecutor;

    /**
     * @param revocacion componente de revocación
     * @param intervalo  pausa entre reconciliaciones
     */
    public PlanificadorRevocacion(final RevocacionSesiones revocacion, final Duration intervalo) {
        this.revocacion = revocacion;
        this.intervalo = intervalo;
    }

    private void sincronizarSeguro() {
        try {
            revocacion.sincronizar();
        } catch (RuntimeException e) {
            log.warn("[REVOCACION] reconciliación fallida: {}", e.getClass().getSimpleName());
        }
    }

    @Override
    public synchronized void start() {
        if (ejecutor != null) {
            return;
        }
        ejecutor = Executors.newSingleThreadScheduledExecutor(tarea -> {
            final Thread hilo = new Thread(tarea, "revocacion-reconciliacion");
            hilo.setDaemon(true);
            return hilo;
        });
        ejecutor.scheduleWithFixedDelay(this::sincronizarSeguro, 0, intervalo.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public synchronized void stop() {
        if (ejecutor == null) {
            return;
        }
        ejecutor.shutdown();
        try {
            if (!ejecutor.awaitTermination(ESPERA_CIERRE_S, TimeUnit.SECONDS)) {
                ejecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            ejecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        ejecutor = null;
    }

    @Override
    public synchronized boolean isRunning() {
        return ejecutor != null;
    }
}
