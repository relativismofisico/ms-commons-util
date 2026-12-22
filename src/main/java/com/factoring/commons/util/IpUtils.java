package com.factoring.commons.util;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.regex.Pattern;

import jakarta.servlet.http.HttpServletRequest;

/**
 * IP del cliente y su forma normalizada para los contadores por IP.
 *
 * <p><b>Desde 0.7.2 (J-71) la IP sale solo de {@link HttpServletRequest#getRemoteAddr()}</b>: las cabeceras
 * {@code X-Forwarded-For} y {@code X-Real-IP} ya no se leen aquí, porque las puede escribir el cliente. Cada servicio
 * resuelve la IP real en Tomcat, antes que cualquier filtro, con su {@code RemoteIpValve}:</p>
 * <pre>
 * server:
 *   forward-headers-strategy: native
 *   tomcat:
 *     remoteip:
 *       remote-ip-header: x-forwarded-for
 *       internal-proxies: ${PROXIES_INTERNOS:127\.0\.0\.1|::1|0:0:0:0:0:0:0:1}
 * </pre>
 * <p>La válvula solo acepta la cabecera si la conexión viene de un proxy de confianza ({@code internal-proxies}) y toma
 * la primera IP que no sea de confianza leyendo de derecha a izquierda; esa IP queda en {@code getRemoteAddr()}. Sin
 * esa configuración, detrás de un balanceador la IP sería la del balanceador.</p>
 */
public final class IpUtils {

    /** Llave de los contadores cuando la petición no trae IP. */
    public static final String SIN_IP = "sin-ip";

    /**
     * Llave común de las dos formas del loopback ({@code 127.0.0.1} y {@code ::1}). Es el nombre canónico de una
     * llave de contador, no una dirección a la que se conecte nada.
     */
    @SuppressWarnings("PMD.AvoidUsingHardCodedIP")
    static final String LOOPBACK = "127.0.0.1";

    private static final Pattern IPV4 = Pattern.compile(
            "((25[0-5]|2[0-4]\\d|1\\d\\d|[1-9]?\\d)\\.){3}(25[0-5]|2[0-4]\\d|1\\d\\d|[1-9]?\\d)");
    private static final Pattern CARACTERES_IPV6 = Pattern.compile("[0-9A-Fa-f:.]{2,45}");
    private static final int BYTES_IPV6 = 16;
    private static final int GRUPOS_PREFIJO_64 = 4;
    private static final int MASCARA_BYTE = 0xFF;
    private static final int BITS_BYTE = 8;

    private IpUtils() {
    }

    /**
     * Devuelve la IP del cliente ya resuelta por Tomcat ({@code RemoteIpValve}, ver la documentación de la clase).
     *
     * @param request petición HTTP entrante
     * @return {@link HttpServletRequest#getRemoteAddr()}; nunca una cabecera que pueda escribir el cliente
     */
    public static String obtenerIp(final HttpServletRequest request) {
        return request.getRemoteAddr();
    }

    /**
     * Forma normalizada de una IP para usarla como llave de un contador por IP (J-71):
     * <ul>
     *   <li>{@code ::1} (y su forma larga) y {@code 127.0.0.1} son la misma llave: {@value #LOOPBACK};</li>
     *   <li>una IPv6 se agrupa por su prefijo /64 ({@code 2001:db8:1:2::/64}): quien tiene una red /64 puede cambiar
     *       de dirección dentro de ella sin escapar del límite;</li>
     *   <li>una IPv6 que lleva una IPv4 ({@code ::ffff:198.51.100.7}) cuenta como esa IPv4;</li>
     *   <li>se quitan corchetes y el identificador de zona ({@code %eth0}); vacía o nula da {@value #SIN_IP};</li>
     *   <li>lo que no es un literal IP queda tal cual (sin espacios). Nunca se consulta DNS.</li>
     * </ul>
     *
     * @param ip IP tal como la entregó {@link #obtenerIp}
     * @return la llave normalizada
     */
    public static String llaveContador(final String ip) {
        if (ip == null || ip.isBlank()) {
            return SIN_IP;
        }
        String valor = ip.trim();
        if (valor.startsWith("[") && valor.endsWith("]")) {
            valor = valor.substring(1, valor.length() - 1);
        }
        final int zona = valor.indexOf('%');
        if (zona >= 0) {
            valor = valor.substring(0, zona);
        }
        if (IPV4.matcher(valor).matches()) {
            return valor;
        }
        if (valor.indexOf(':') < 0 || !CARACTERES_IPV6.matcher(valor).matches()) {
            return valor;
        }
        final byte[] bytes;
        try {
            // con ':' InetAddress lo trata como literal IPv6 y no consulta DNS
            bytes = InetAddress.getByName(valor).getAddress();
        } catch (UnknownHostException e) {
            return valor;
        }
        if (bytes.length != BYTES_IPV6) {
            return ipv4Texto(bytes);
        }
        if (esLoopbackIpv6(bytes)) {
            return LOOPBACK;
        }
        final StringBuilder prefijo = new StringBuilder();
        for (int grupo = 0; grupo < GRUPOS_PREFIJO_64; grupo++) {
            final int valorGrupo = ((bytes[2 * grupo] & MASCARA_BYTE) << BITS_BYTE) | (bytes[2 * grupo + 1] & MASCARA_BYTE);
            prefijo.append(Integer.toHexString(valorGrupo)).append(':');
        }
        return prefijo.append(":/64").toString();
    }

    private static boolean esLoopbackIpv6(final byte[] bytes) {
        for (int i = 0; i < BYTES_IPV6 - 1; i++) {
            if (bytes[i] != 0) {
                return false;
            }
        }
        return bytes[BYTES_IPV6 - 1] == 1;
    }

    private static String ipv4Texto(final byte[] bytes) {
        final StringBuilder texto = new StringBuilder();
        for (int i = 0; i < bytes.length; i++) {
            if (i > 0) {
                texto.append('.');
            }
            texto.append(bytes[i] & MASCARA_BYTE);
        }
        return texto.toString();
    }
}
