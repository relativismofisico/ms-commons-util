package com.factoring.commons.revocacion;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Copia en memoria de los cortes, por instancia: {@code uid} → segundo del corte ({@code floor(corteMs / 1000)}).
 * Aplicar un corte es tomar el máximo, así que da igual el orden y repetir un evento no cambia nada.
 */
public class CopiaLocalCortes {

    private static final long MS_POR_SEGUNDO = 1000L;

    private final Map<Long, Long> cortes = new ConcurrentHashMap<>();

    /**
     * Aplica un corte (se queda con el mayor).
     *
     * @param uid     id del usuario
     * @param corteMs milisegundos del corte
     */
    public void aplicar(final long uid, final long corteMs) {
        cortes.merge(uid, Math.floorDiv(corteMs, MS_POR_SEGUNDO), Math::max);
    }

    /**
     * @param uid id del usuario
     * @return el segundo del corte de ese usuario, o {@code null} si no tiene
     */
    public Long corteSegundos(final long uid) {
        return cortes.get(uid);
    }

    /**
     * Olvida los cortes anteriores a un instante: ya no hay tokens vivos emitidos antes de ellos.
     *
     * @param limiteSegundos se borran los cortes con segundo menor que este
     * @return cortes borrados
     */
    public int purgarAnteriores(final long limiteSegundos) {
        final int antes = cortes.size();
        cortes.values().removeIf(segundo -> segundo < limiteSegundos);
        return antes - cortes.size();
    }

    /**
     * @return cortes en memoria
     */
    public int tamano() {
        return cortes.size();
    }
}
