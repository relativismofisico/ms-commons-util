package com.factoring.commons.revocacion;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * Escribe la respuesta de una petición rechazada por la revocación (401 o 503), con el DTO de error de cada servicio.
 * {@link #json()} es una implementación mínima: {@code {"codigo": "...", "mensaje": "..."}}.
 */
@FunctionalInterface
public interface RevocacionResponseWriter {

    /** Mensaje del 401 de un token cortado. */
    String MENSAJE_REVOCADA = "Tu sesión fue cerrada. Inicia sesión otra vez.";

    /** Mensaje del 503 de una escritura antes de la primera sincronización. */
    String MENSAJE_SIN_SINCRONIZAR = "El servicio se está iniciando. Intenta de nuevo en unos segundos.";

    /**
     * Escribe el cuerpo; el estado HTTP ya está puesto (401 o 503).
     *
     * @param request   petición rechazada
     * @param response  respuesta
     * @param resultado {@link ResultadoRevocacion#REVOCADA}, {@link ResultadoRevocacion#SIN_UID} o
     *                  {@link ResultadoRevocacion#SIN_SINCRONIZAR}
     * @throws IOException si no se puede escribir
     */
    void escribir(HttpServletRequest request, HttpServletResponse response, ResultadoRevocacion resultado)
            throws IOException;

    /**
     * @param resultado resultado que no permite la petición
     * @return el código de error que le corresponde
     */
    static String codigo(final ResultadoRevocacion resultado) {
        if (resultado == ResultadoRevocacion.SIN_SINCRONIZAR) {
            return RevocacionConstantes.CODIGO_SIN_SINCRONIZAR;
        }
        return RevocacionConstantes.CODIGO_SESION_REVOCADA;
    }

    /**
     * @return escritor JSON mínimo con {@code codigo} y {@code mensaje}
     */
    static RevocacionResponseWriter json() {
        return (request, response, resultado) -> {
            String mensaje = MENSAJE_REVOCADA;
            if (resultado == ResultadoRevocacion.SIN_SINCRONIZAR) {
                mensaje = MENSAJE_SIN_SINCRONIZAR;
            }
            response.setContentType("application/json");
            response.setCharacterEncoding(StandardCharsets.UTF_8.name());
            response.getWriter().write("{\"codigo\":\"" + codigo(resultado) + "\",\"mensaje\":\"" + mensaje + "\"}");
        };
    }
}
