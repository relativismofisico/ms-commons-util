package com.factoring.commons.revocacion;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

/**
 * Métricas de la revocación, si el servicio tiene Micrometer. Es un {@code MeterBinder}: las registra el
 * {@code MeterRegistry} de Spring Boot Actuator al arrancar.
 *
 * <ul>
 *   <li>{@value #VERIFICACIONES} (contador, tag {@code resultado}): decisiones por petición;</li>
 *   <li>{@value #SINCRONIZADA} (gauge 0/1) y {@value #DIFUSION} (gauge 0/1);</li>
 *   <li>{@value #REDIS_DISPONIBLE} (gauge 0/1) y {@value #REDIS_APERTURAS} (contador);</li>
 *   <li>{@value #CORTES_LOCALES} (gauge), {@value #EVENTOS} (contador), {@value #RECONCILIACIONES} (contador, tag
 *       {@code resultado}).</li>
 * </ul>
 */
public class RevocacionMetricas implements MeterBinder {

    /** Decisiones por resultado. */
    public static final String VERIFICACIONES = "revocacion.verificaciones";
    /** 1 desde la primera sincronización. */
    public static final String SINCRONIZADA = "revocacion.sincronizada";
    /** 1 si el consumidor de difusión está leyendo el topic. */
    public static final String DIFUSION = "revocacion.difusion.conectada";
    /** 1 si el cortocircuito de Redis está cerrado. */
    public static final String REDIS_DISPONIBLE = "revocacion.redis.disponible";
    /** Aperturas del cortocircuito de Redis. */
    public static final String REDIS_APERTURAS = "revocacion.redis.no_disponible";
    /** Cortes en la copia local. */
    public static final String CORTES_LOCALES = "revocacion.cortes.locales";
    /** Cortes recibidos por la difusión. */
    public static final String EVENTOS = "revocacion.eventos.aplicados";
    /** Sincronizaciones por resultado. */
    public static final String RECONCILIACIONES = "revocacion.reconciliaciones";

    private static final String TAG_RESULTADO = "resultado";

    private final RevocacionSesiones revocacion;

    /**
     * @param revocacion componente de revocación
     */
    public RevocacionMetricas(final RevocacionSesiones revocacion) {
        this.revocacion = revocacion;
    }

    @Override
    public void bindTo(final MeterRegistry registry) {
        for (final ResultadoRevocacion resultado : ResultadoRevocacion.values()) {
            FunctionCounter.builder(VERIFICACIONES, revocacion, r -> r.resultados(resultado))
                    .description("Decisiones de revocación por petición con token de usuario")
                    .tag(TAG_RESULTADO, resultado.name()).register(registry);
        }
        Gauge.builder(SINCRONIZADA, revocacion, r -> uno(r.sincronizada()))
                .description("1 desde la primera carga completa de cortes").register(registry);
        Gauge.builder(DIFUSION, revocacion, r -> uno(r.difusionConectada()))
                .description("1 si el consumidor de la difusión de cortes está leyendo el topic").register(registry);
        Gauge.builder(REDIS_DISPONIBLE, revocacion, r -> uno(r.redisDisponible()))
                .description("1 si el cortocircuito de Redis de la revocación está cerrado").register(registry);
        FunctionCounter.builder(REDIS_APERTURAS, revocacion, RevocacionSesiones::aperturasRedis)
                .description("Veces que se abrió el cortocircuito de Redis de la revocación").register(registry);
        Gauge.builder(CORTES_LOCALES, revocacion, RevocacionSesiones::cortesLocales)
                .description("Cortes vigentes en la copia local").register(registry);
        FunctionCounter.builder(EVENTOS, revocacion, RevocacionSesiones::eventosAplicados)
                .description("Cortes recibidos por la difusión").register(registry);
        FunctionCounter.builder(RECONCILIACIONES, revocacion, RevocacionSesiones::reconciliaciones)
                .description("Sincronizaciones de la copia local").tag(TAG_RESULTADO, "ok").register(registry);
        FunctionCounter.builder(RECONCILIACIONES, revocacion, RevocacionSesiones::reconciliacionesFallidas)
                .description("Sincronizaciones de la copia local").tag(TAG_RESULTADO, "sin_fuente").register(registry);
    }

    private static double uno(final boolean valor) {
        if (valor) {
            return 1;
        }
        return 0;
    }
}
