package com.factoring.commons.web;

import java.io.IOException;
import java.util.List;

import com.factoring.commons.redis.CortocircuitoRedis;
import com.factoring.commons.redis.RedisNoDisponibleException;
import com.factoring.commons.util.IpUtils;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Límite de solicitudes por IP, respaldado por Redis (compartido entre todas
 * las instancias del servicio detrás del load balancer) — corre ANTES del
 * filtro JWT de cada backend, así rechaza tráfico abusivo sin gastar CPU en
 * validar token, y cubre todos los endpoints, no solo login.
 *
 * <p>Extraída a la librería compartida en la Fase 11 del pipeline de
 * mantenibilidad: el mecanismo (INCR en Redis + EXPIRE solo en el primer
 * hit de la ventana, mismo patrón de key {@code ratelimit:<servicio>:<ip>})
 * era idéntico en los 10 backends — lo único que variaba de verdad era el
 * formato del cuerpo del error 429, que queda inyectado vía
 * {@link RateLimitResponseWriter} en vez de fijo acá.
 *
 * <p>Desde 0.7.0 (J-21) cada consulta a Redis está acotada por un {@link CortocircuitoRedis} (100 ms por defecto,
 * se abre con 5 fallos en 10 s): si Redis no responde a tiempo, falla o el cortocircuito está abierto, la petición
 * PASA sin límite (modo degradado) y queda la alerta {@code [RATE-LIMIT-REDIS-CAIDO]}. Antes, con Redis colgado,
 * cada petición de cada servicio esperaba el timeout de comando de Lettuce (60 s) y terminaba en error.</p>
 */
@Slf4j
public class RateLimitFilter extends OncePerRequestFilter {

    private static final String ACTUATOR = "/actuator";

    /**
     * S-25: incremento y caducidad en un solo paso atómico dentro de Redis. Antes eran dos órdenes (INCR y, solo si la
     * cuenta valía 1, EXPIRE): si el EXPIRE no llegaba a aplicarse (Redis caído o reiniciado entre las dos), la clave
     * quedaba sin caducidad y esa IP quedaba bloqueada para siempre. Además, red de seguridad: si la clave ya existe sin
     * caducidad (TTL -1, p. ej. heredada de una versión anterior), se la vuelve a poner en esta misma llamada.
     */
    static final String SCRIPT_CONTAR = String.join("\n",
            "local c = redis.call('INCR', KEYS[1])",
            "if c == 1 or redis.call('TTL', KEYS[1]) < 0 then",
            "  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[1]))",
            "end",
            "return c");

    private static final RedisScript<Long> CONTAR = new DefaultRedisScript<>(SCRIPT_CONTAR, Long.class);

    private final StringRedisTemplate redisTemplate;
    private final String keyPrefix;
    private final boolean enabled;
    private final long maxRequests;
    private final long windowSeconds;
    private final RateLimitResponseWriter responseWriter;
    private final CortocircuitoRedis cortocircuito;

    /**
     * Construye el filtro con el template de Redis, los límites configurados
     * y la estrategia de escritura del error 429.
     *
     * @param redisTemplate  template de Redis para operaciones String
     * @param serviceName    nombre corto del servicio, usado como parte de la
     *                       key de Redis ({@code ratelimit:<serviceName>:<ip>})
     *                       — típicamente {@code spring.application.name}
     * @param enabled        si el límite está activo (permite desactivarlo por ambiente)
     * @param maxRequests    máximo de solicitudes permitidas por IP dentro de la ventana
     * @param windowSeconds  duración de la ventana, en segundos
     * @param responseWriter escribe el cuerpo de la respuesta 429 con el DTO
     *                       de error propio de cada backend consumidor
     */
    public RateLimitFilter(final StringRedisTemplate redisTemplate, final String serviceName,
            final boolean enabled, final long maxRequests, final long windowSeconds,
            final RateLimitResponseWriter responseWriter) {
        this(redisTemplate, serviceName, enabled, maxRequests, windowSeconds, responseWriter,
                new CortocircuitoRedis("rate-limit"));
    }

    /**
     * Como el otro constructor, con un cortocircuito propio (tiempos distintos o compartido con otra pieza).
     *
     * @param redisTemplate  template de Redis para operaciones String
     * @param serviceName    nombre corto del servicio, parte de la key de Redis
     * @param enabled        si el límite está activo
     * @param maxRequests    máximo de solicitudes por IP dentro de la ventana
     * @param windowSeconds  duración de la ventana, en segundos
     * @param responseWriter escribe el cuerpo de la respuesta 429
     * @param cortocircuito  acota cada consulta a Redis; con Redis no disponible la petición pasa
     */
    public RateLimitFilter(final StringRedisTemplate redisTemplate, final String serviceName,
            final boolean enabled, final long maxRequests, final long windowSeconds,
            final RateLimitResponseWriter responseWriter, final CortocircuitoRedis cortocircuito) {
        this.cortocircuito = cortocircuito;
        this.redisTemplate = redisTemplate;
        this.keyPrefix = "ratelimit:" + serviceName + ":";
        this.enabled = enabled;
        this.maxRequests = maxRequests;
        this.windowSeconds = windowSeconds;
        this.responseWriter = responseWriter;
    }

    @Override
    protected void doFilterInternal(final HttpServletRequest request, final HttpServletResponse response,
            final FilterChain filterChain) throws ServletException, IOException {
        // Actuator fuera del límite (y sin consultar Redis): si Redis no responde, la liveness/readiness no
        // debe fallar con él (ms-commons-util#7). Se decide aquí y no en shouldNotFilter porque los
        // consumidores lo sobreescriben para sus propias exenciones.
        if (!enabled || esActuator(request)) {
            filterChain.doFilter(request, response);
            return;
        }

        final String ip = IpUtils.obtenerIp(request);
        // J-71: ::1 y 127.0.0.1 comparten contador y las IPv6 se agrupan por su /64
        final String key = keyPrefix + IpUtils.llaveContador(ip);
        final Long count;
        try {
            count = cortocircuito.ejecutar(() -> contar(key));
        } catch (RedisNoDisponibleException e) {
            log.debug("[RateLimitFilter] sin Redis, la petición pasa sin límite: {}", e.getMessage());
            filterChain.doFilter(request, response);
            return;
        }

        if (count != null && count > maxRequests) {
            log.warn("[RateLimitFilter] IP {} supero el limite de {} solicitudes en {}s en {}",
                    ip, maxRequests, windowSeconds, request.getRequestURI());
            response.setStatus(HttpStatus.TOO_MANY_REQUESTS.value());
            response.setHeader("Retry-After", String.valueOf(windowSeconds));
            responseWriter.writeBody(request, response);
            return;
        }

        filterChain.doFilter(request, response);
    }

    private Long contar(final String key) {
        return redisTemplate.execute(CONTAR, List.of(key), String.valueOf(windowSeconds));
    }

    /**
     * @param request petición en curso
     * @return {@code true} si la ruta, sin el context-path, es {@code /actuator} o está bajo {@code /actuator/}
     */
    private static boolean esActuator(final HttpServletRequest request) {
        final String uri = request.getRequestURI();
        if (uri == null) {
            return false;
        }
        String ruta = uri;
        final String contextPath = request.getContextPath();
        if (contextPath != null && !contextPath.isEmpty() && uri.startsWith(contextPath)) {
            ruta = uri.substring(contextPath.length());
        }
        return ACTUATOR.equals(ruta) || ruta.startsWith(ACTUATOR + "/");
    }
}
