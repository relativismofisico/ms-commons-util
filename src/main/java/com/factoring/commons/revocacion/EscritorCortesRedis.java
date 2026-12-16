package com.factoring.commons.revocacion;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import com.factoring.commons.redis.CortocircuitoRedis;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;

/**
 * Escribe los cortes en Redis: SOLO lo usa ms-security-util ({@code revocacion.escritor.enabled=true}), que es el único
 * que emite cortes. Cada escritura es un máximo, así que repetirla (reaseguro desde el relay del outbox o desde el job
 * de arranque) nunca retrocede un corte.
 *
 * <p>Un script Lua, atómico: {@code SET revocacion:corte:<uid> max(actual, corteMs)} con TTL = vida máxima, y
 * {@code ZADD revocacion:cortes GT corteMs uid}. Requiere Redis 6.2 o posterior ({@code ZADD GT}).</p>
 */
@Slf4j
public class EscritorCortesRedis {

    /** KEYS[1] = clave del corte, KEYS[2] = índice; ARGV[1] = corteMs, ARGV[2] = TTL en ms, ARGV[3] = uid. */
    static final String SCRIPT = """
            local actual = tonumber(redis.call('GET', KEYS[1]) or '0')
            local nuevo = tonumber(ARGV[1])
            redis.call('ZADD', KEYS[2], 'GT', ARGV[1], ARGV[3])
            if nuevo > actual then
              redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
              return 1
            end
            return 0
            """;

    private static final RedisScript<Long> SCRIPT_CORTE = new DefaultRedisScript<>(SCRIPT, Long.class);

    private final StringRedisTemplate redis;
    private final CortocircuitoRedis cortocircuito;
    private final Duration vidaMaxima;
    private final Clock reloj;

    /**
     * @param redis         template de Redis de security
     * @param cortocircuito cortocircuito de las escrituras (100 ms, J-21)
     * @param vidaMaxima    TTL del corte: vida del token más largo en circulación más margen (25 h por defecto)
     * @param reloj         reloj de la limpieza del índice
     */
    public EscritorCortesRedis(final StringRedisTemplate redis, final CortocircuitoRedis cortocircuito,
            final Duration vidaMaxima, final Clock reloj) {
        this.redis = redis;
        this.cortocircuito = cortocircuito;
        this.vidaMaxima = vidaMaxima;
        this.reloj = reloj;
    }

    /**
     * Escribe un corte (o lo reasegura).
     *
     * @param uid     id del usuario
     * @param corteMs milisegundos del corte
     * @return {@code true} si subió el corte guardado; {@code false} si ya había uno igual o mayor
     * @throws com.factoring.commons.redis.RedisNoDisponibleException si Redis no responde a tiempo; quien llama lo
     *                                                                deja asentado para el reaseguro
     */
    public boolean registrar(final long uid, final long corteMs) {
        final Long cambio = cortocircuito.ejecutar(() -> redis.execute(SCRIPT_CORTE,
                List.of(RevocacionConstantes.claveCorte(uid), RevocacionConstantes.CLAVE_INDICE_CORTES),
                String.valueOf(corteMs), String.valueOf(vidaMaxima.toMillis()), String.valueOf(uid)));
        return cambio != null && cambio == 1L;
    }

    /**
     * Reaseguro: vuelve a escribir cortes leídos de la base (job de arranque y periódico de security).
     *
     * @param cortes {@code uid} → {@code corteMs}
     * @return cortes que no estaban (o estaban más viejos) en Redis
     */
    public int reasegurar(final Map<Long, Long> cortes) {
        int subidos = 0;
        for (final Map.Entry<Long, Long> corte : cortes.entrySet()) {
            if (registrar(corte.getKey(), corte.getValue())) {
                subidos++;
            }
        }
        if (subidos > 0) {
            log.warn("[REVOCACION-REASEGURADA] {} cortes faltaban en Redis y se volvieron a escribir", subidos);
        }
        return subidos;
    }

    /**
     * Quita del índice los cortes que ya no afectan a ningún token vivo (las claves por usuario vencen solas por TTL).
     *
     * @return miembros quitados
     */
    public long limpiarIndice() {
        final long limite = reloj.millis() - vidaMaxima.toMillis();
        final Long quitados = cortocircuito.ejecutar(() -> redis.opsForZSet()
                .removeRangeByScore(RevocacionConstantes.CLAVE_INDICE_CORTES, Double.NEGATIVE_INFINITY, limite - 1));
        if (quitados == null) {
            return 0;
        }
        return quitados;
    }
}
