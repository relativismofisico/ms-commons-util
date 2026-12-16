package com.factoring.commons.revocacion;

import java.util.Map;

/** De dónde se leen los cortes vigentes para la carga inicial y la reconciliación. */
@FunctionalInterface
public interface FuenteCortes {

    /**
     * Cortes vigentes.
     *
     * @param desdeMs solo los cortes con {@code corteMs >= desdeMs} (los anteriores ya no afectan a ningún token vivo)
     * @return {@code uid} → {@code corteMs}
     * @throws RuntimeException si la fuente no responde; quien llama decide si prueba otra
     */
    Map<Long, Long> cortesDesde(long desdeMs);
}
