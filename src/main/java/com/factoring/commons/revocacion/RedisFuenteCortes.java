package com.factoring.commons.revocacion;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;

/**
 * Cortes vigentes desde el índice {@value RevocacionConstantes#CLAVE_INDICE_CORTES} de Redis
 * ({@code ZRANGEBYSCORE <desde> +inf WITHSCORES}). Una sola consulta, sin {@code SCAN}.
 */
public class RedisFuenteCortes implements FuenteCortes {

    private final StringRedisTemplate redis;

    /**
     * @param redis template de Redis del servicio
     */
    public RedisFuenteCortes(final StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public Map<Long, Long> cortesDesde(final long desdeMs) {
        final Set<ZSetOperations.TypedTuple<String>> tuplas = redis.opsForZSet()
                .rangeByScoreWithScores(RevocacionConstantes.CLAVE_INDICE_CORTES, desdeMs, Double.POSITIVE_INFINITY);
        final Map<Long, Long> cortes = new HashMap<>();
        if (tuplas == null) {
            return cortes;
        }
        for (final ZSetOperations.TypedTuple<String> tupla : tuplas) {
            final Long uid = numero(tupla.getValue());
            final Double score = tupla.getScore();
            if (uid != null && score != null) {
                cortes.merge(uid, score.longValue(), Math::max);
            }
        }
        return cortes;
    }

    private static Long numero(final String texto) {
        if (texto == null) {
            return null;
        }
        try {
            return Long.valueOf(texto);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
