package com.factoring.commons.redis;

/**
 * Redis no respondió a tiempo, falló, o el cortocircuito está abierto y ni siquiera se intentó. Quien la recibe decide
 * el modo degradado (dejar pasar, decidir con la copia local, 503).
 */
public class RedisNoDisponibleException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * @param mensaje motivo, sin datos de la petición
     */
    public RedisNoDisponibleException(final String mensaje) {
        super(mensaje);
    }

    /**
     * @param mensaje motivo, sin datos de la petición
     * @param causa   error original
     */
    public RedisNoDisponibleException(final String mensaje, final Throwable causa) {
        super(mensaje, causa);
    }
}
