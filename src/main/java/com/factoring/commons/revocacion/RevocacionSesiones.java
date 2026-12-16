package com.factoring.commons.revocacion;

import java.time.Clock;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import com.factoring.commons.redis.CortocircuitoRedis;
import com.factoring.commons.redis.RedisNoDisponibleException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Decide si un token de usuario ya validado (firma y vencimiento) sigue valiendo o quedó cortado (S-12, diseño D+).
 *
 * <p>Por petición: primero la copia local (microsegundos); si no la corta, {@code GET revocacion:corte:<uid>} en
 * Redis, acotado por el {@link CortocircuitoRedis} (100 ms). Con Redis caído decide solo con la copia local, que
 * alimentan la difusión por Kafka ({@link ConsumidorDifusionRevocacion}) y la reconciliación periódica
 * ({@link PlanificadorRevocacion}). Un token se rechaza si {@code iat <= floor(corteMs / 1000)}: el del mismo segundo
 * del corte también (lado seguro).</p>
 *
 * <p>Antes de la primera sincronización (carga inicial desde Redis o desde la {@link FuenteCortesRespaldo}) y con
 * Redis caído, las escrituras reciben {@link ResultadoRevocacion#SIN_SINCRONIZAR} y las lecturas pasan (J-20).</p>
 */
@Slf4j
public class RevocacionSesiones {

    private static final long MS_POR_SEGUNDO = 1000L;

    private final StringRedisTemplate redis;
    private final CortocircuitoRedis cortocircuito;
    private final FuenteCortes fuenteRedis;
    private final FuenteCortesRespaldo respaldo;
    private final Duration vidaMaxima;
    private final Clock reloj;
    private final CopiaLocalCortes copia = new CopiaLocalCortes();
    private final Map<ResultadoRevocacion, AtomicLong> resultados = new EnumMap<>(ResultadoRevocacion.class);
    private final AtomicLong eventosAplicados = new AtomicLong();
    private final AtomicLong reconciliaciones = new AtomicLong();
    private final AtomicLong reconciliacionesFallidas = new AtomicLong();
    private final AtomicBoolean sincronizada = new AtomicBoolean();
    private final AtomicBoolean difusionConectada = new AtomicBoolean();
    private final AtomicLong ultimaSincronizacionMs = new AtomicLong();

    /**
     * @param redis         template de Redis del servicio
     * @param cortocircuito cortocircuito de las operaciones de Redis de la revocación
     * @param respaldo      fuente de cortes si Redis no responde; {@code null} si el servicio no tiene
     * @param vidaMaxima    vida del token más largo en circulación más margen (25 h por defecto): los cortes más
     *                      viejos ya no afectan a ningún token vivo
     * @param reloj         reloj de la purga y de la carga
     */
    public RevocacionSesiones(final StringRedisTemplate redis, final CortocircuitoRedis cortocircuito,
            final FuenteCortesRespaldo respaldo, final Duration vidaMaxima, final Clock reloj) {
        this.redis = redis;
        this.cortocircuito = cortocircuito;
        this.fuenteRedis = new RedisFuenteCortes(redis);
        this.respaldo = respaldo;
        this.vidaMaxima = vidaMaxima;
        this.reloj = reloj;
        for (final ResultadoRevocacion resultado : ResultadoRevocacion.values()) {
            resultados.put(resultado, new AtomicLong());
        }
    }

    /**
     * Decide sobre un token de usuario ya validado.
     *
     * @param uid         claim {@code uid} del token; {@code null} si no lo trae
     * @param iatSegundos claim {@code iat} del token, en segundos
     * @param escritura   {@code true} para POST, PUT, PATCH y DELETE
     * @return qué hacer con la petición
     */
    public ResultadoRevocacion verificar(final Long uid, final long iatSegundos, final boolean escritura) {
        return contar(decidir(uid, iatSegundos, escritura));
    }

    private ResultadoRevocacion decidir(final Long uid, final long iatSegundos, final boolean escritura) {
        if (uid == null) {
            return ResultadoRevocacion.SIN_UID;
        }
        if (cortado(copia.corteSegundos(uid), iatSegundos)) {
            return ResultadoRevocacion.REVOCADA;
        }
        final String valor;
        try {
            valor = cortocircuito.ejecutar(() -> redis.opsForValue().get(RevocacionConstantes.claveCorte(uid)));
        } catch (RedisNoDisponibleException e) {
            if (escritura && !sincronizada.get()) {
                return ResultadoRevocacion.SIN_SINCRONIZAR;
            }
            return ResultadoRevocacion.PERMITIDA;
        }
        final Long corteMs = numero(valor);
        if (corteMs == null) {
            return ResultadoRevocacion.PERMITIDA;
        }
        copia.aplicar(uid, corteMs);
        if (cortado(copia.corteSegundos(uid), iatSegundos)) {
            return ResultadoRevocacion.REVOCADA;
        }
        return ResultadoRevocacion.PERMITIDA;
    }

    private static boolean cortado(final Long corteSegundos, final long iatSegundos) {
        return corteSegundos != null && iatSegundos <= corteSegundos;
    }

    private ResultadoRevocacion contar(final ResultadoRevocacion resultado) {
        resultados.get(resultado).incrementAndGet();
        return resultado;
    }

    /**
     * Aplica un corte recibido por la difusión (idempotente: se queda con el máximo).
     *
     * @param uid     id del usuario
     * @param corteMs milisegundos del corte
     */
    public void aplicarCorte(final long uid, final long corteMs) {
        copia.aplicar(uid, corteMs);
        eventosAplicados.incrementAndGet();
    }

    /**
     * Carga todos los cortes vigentes: desde Redis (el índice) o, si no responde, desde la fuente de respaldo. Purga
     * de la copia local los cortes que ya no afectan a ningún token vivo. La primera vez que sale bien marca la
     * instancia como sincronizada. La usan la carga inicial y la reconciliación periódica.
     *
     * @return {@code true} si se pudo leer alguna fuente
     */
    public boolean sincronizar() {
        final long ahoraMs = reloj.millis();
        final long desdeMs = ahoraMs - vidaMaxima.toMillis();
        Map<Long, Long> cortes = null;
        boolean desdeRespaldo = false;
        try {
            cortes = cortocircuito.ejecutar(() -> fuenteRedis.cortesDesde(desdeMs));
        } catch (RedisNoDisponibleException e) {
            if (respaldo != null) {
                cortes = leerRespaldo(desdeMs).orElse(null);
                desdeRespaldo = cortes != null;
            }
        }
        if (cortes == null) {
            reconciliacionesFallidas.incrementAndGet();
            if (!sincronizada.get()) {
                log.error("[REVOCACION-SIN-SINCRONIZAR] sin Redis ni respaldo: las escrituras responden 503 hasta la "
                        + "primera sincronización");
            }
            alertarSiDegradada();
            return false;
        }
        cortes.forEach(copia::aplicar);
        copia.purgarAnteriores(Math.floorDiv(desdeMs, MS_POR_SEGUNDO));
        if (desdeRespaldo) {
            log.warn("[REVOCACION-RECONSTRUIDA] {} cortes cargados desde el respaldo (Redis no respondió)", cortes.size());
        }
        if (!sincronizada.getAndSet(true)) {
            log.info("[REVOCACION] instancia sincronizada: {} cortes vigentes", copia.tamano());
        }
        ultimaSincronizacionMs.set(ahoraMs);
        reconciliaciones.incrementAndGet();
        alertarSiDegradada();
        return true;
    }

    private Optional<Map<Long, Long>> leerRespaldo(final long desdeMs) {
        try {
            return Optional.ofNullable(respaldo.cortesDesde(desdeMs));
        } catch (RuntimeException e) {
            log.warn("[REVOCACION] el respaldo de cortes no respondió: {}", e.getClass().getSimpleName());
            return Optional.empty();
        }
    }

    private void alertarSiDegradada() {
        if (!difusionConectada.get() && cortocircuito.estaAbierto()) {
            log.error("[REVOCACION-DEGRADADA] Redis y Kafka no disponibles: los cortes nuevos no llegan a esta instancia "
                    + "hasta que vuelva uno de los dos");
        }
    }

    /**
     * Lo informa el consumidor de la difusión.
     *
     * @param conectada {@code true} si está leyendo el topic
     */
    public void marcarDifusion(final boolean conectada) {
        difusionConectada.set(conectada);
    }

    /**
     * @return {@code true} desde la primera carga completa de cortes
     */
    public boolean sincronizada() {
        return sincronizada.get();
    }

    /**
     * @return {@code true} si el consumidor de la difusión está leyendo el topic
     */
    public boolean difusionConectada() {
        return difusionConectada.get();
    }

    /**
     * @return milisegundos de la última sincronización correcta (0 si nunca)
     */
    public long ultimaSincronizacionMs() {
        return ultimaSincronizacionMs.get();
    }

    /**
     * @return cortes en la copia local
     */
    public int cortesLocales() {
        return copia.tamano();
    }

    /**
     * @param resultado resultado de {@link #verificar}
     * @return cuántas veces se devolvió
     */
    public long resultados(final ResultadoRevocacion resultado) {
        return resultados.get(resultado).get();
    }

    /**
     * @return cortes recibidos por la difusión
     */
    public long eventosAplicados() {
        return eventosAplicados.get();
    }

    /**
     * @return sincronizaciones correctas
     */
    public long reconciliaciones() {
        return reconciliaciones.get();
    }

    /**
     * @return sincronizaciones sin ninguna fuente disponible
     */
    public long reconciliacionesFallidas() {
        return reconciliacionesFallidas.get();
    }

    /**
     * @return {@code true} si el cortocircuito de Redis de la revocación está cerrado
     */
    public boolean redisDisponible() {
        return !cortocircuito.estaAbierto();
    }

    /**
     * @return veces que se abrió el cortocircuito de Redis de la revocación
     */
    public long aperturasRedis() {
        return cortocircuito.aperturas();
    }

    private static Long numero(final String texto) {
        if (texto == null) {
            return null;
        }
        try {
            return Long.valueOf(texto.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
