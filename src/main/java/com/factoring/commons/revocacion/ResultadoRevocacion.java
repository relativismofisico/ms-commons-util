package com.factoring.commons.revocacion;

/** Qué hacer con una petición con token de usuario. */
public enum ResultadoRevocacion {

    /** El token no está cortado: sigue. */
    PERMITIDA,

    /** El token es anterior (o del mismo segundo) al corte de su usuario: 401 {@code SESION_REVOCADA}. */
    REVOCADA,

    /** Token de usuario sin {@code uid} (emitido antes de S-12): 401 {@code SESION_REVOCADA} (J-18). */
    SIN_UID,

    /**
     * Escritura antes de la primera sincronización, con Redis caído: 503 {@code REVOCACION_SIN_SINCRONIZAR} (J-20).
     * Las lecturas pasan.
     */
    SIN_SINCRONIZAR;

    /**
     * @return {@code true} si la petición sigue
     */
    public boolean permite() {
        return this == PERMITIDA;
    }
}
