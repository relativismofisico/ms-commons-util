package com.factoring.commons.web

import com.factoring.commons.redis.CortocircuitoRedis
import com.factoring.commons.redis.RelojMutable
import jakarta.servlet.FilterChain
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.data.redis.core.ValueOperations
import spock.lang.Specification

import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class RateLimitFilterSpec extends Specification {

    private static final long MAX_REQUESTS = 10L
    private static final long WINDOW_SECONDS = 60L
    // 203.0.113.0/24 es el rango TEST-NET-3 reservado por RFC 5737 para documentación/pruebas
    private static final String IP = "203.0.113.10"

    StringRedisTemplate redisTemplate = Mock()
    ValueOperations<String, String> valueOperations = Mock()
    RateLimitResponseWriter responseWriter = Mock()
    HttpServletRequest request = Mock()
    HttpServletResponse response = Mock()
    FilterChain filterChain = Mock()

    RateLimitFilter filter
    // Tiempo holgado: los mocks responden en el hilo del cortocircuito y un runner lento no debe cortar a 100 ms
    CortocircuitoRedis cortocircuito = new CortocircuitoRedis("rate-limit-prueba", Duration.ofSeconds(5), 2,
            Duration.ofSeconds(10), Duration.ofSeconds(30), new RelojMutable())

    def setup() {
        filter = new RateLimitFilter(redisTemplate, "test-service", true, MAX_REQUESTS, WINDOW_SECONDS, responseWriter,
                cortocircuito)
        request.getRemoteAddr() >> IP
        redisTemplate.opsForValue() >> valueOperations
    }

    def "deshabilitado continúa la cadena sin tocar Redis"() {
        given:
        def disabledFilter = new RateLimitFilter(redisTemplate, "test-service", false, MAX_REQUESTS, WINDOW_SECONDS, responseWriter)

        when:
        disabledFilter.doFilterInternal(request, response, filterChain)

        then:
        1 * filterChain.doFilter(request, response)
        0 * redisTemplate._
    }

    def "dentro del límite continúa la cadena"() {
        given:
        request.getHeader("X-Forwarded-For") >> null
        valueOperations.increment(_ as String) >> 5L

        when:
        filter.doFilterInternal(request, response, filterChain)

        then:
        1 * filterChain.doFilter(request, response)
        0 * response.setStatus(429)
        0 * responseWriter.writeBody(_, _)
    }

    def "primera solicitud de la ventana setea el TTL"() {
        given:
        request.getHeader("X-Forwarded-For") >> null
        valueOperations.increment(_ as String) >> 1L

        when:
        filter.doFilterInternal(request, response, filterChain)

        then:
        1 * redisTemplate.expire("ratelimit:test-service:" + IP, Duration.ofSeconds(WINDOW_SECONDS))
    }

    def "solicitudes siguientes dentro de la ventana no vuelven a setear el TTL"() {
        given:
        request.getHeader("X-Forwarded-For") >> null
        valueOperations.increment(_ as String) >> 2L

        when:
        filter.doFilterInternal(request, response, filterChain)

        then:
        0 * redisTemplate.expire(_, _)
    }

    def "supera el límite: responde 429, delega el cuerpo al writer, no continúa la cadena"() {
        given:
        request.getHeader("X-Forwarded-For") >> null
        valueOperations.increment(_ as String) >> (MAX_REQUESTS + 1)

        when:
        filter.doFilterInternal(request, response, filterChain)

        then:
        0 * filterChain.doFilter(_, _)
        1 * response.setStatus(429)
        1 * response.setHeader("Retry-After", String.valueOf(WINDOW_SECONDS))
        1 * responseWriter.writeBody(request, response)
    }

    def "usa la IP de X-Forwarded-For cuando está presente, no la del socket"() {
        given:
        request.getHeader("X-Forwarded-For") >> "198.51.100.7, 10.0.0.1"
        valueOperations.increment(_ as String) >> 1L

        when:
        filter.doFilterInternal(request, response, filterChain)

        then:
        1 * valueOperations.increment("ratelimit:test-service:198.51.100.7")
    }

    def "actuator (#uri, context-path '#contexto') continúa la cadena sin consultar Redis"() {
        given:
        def peticion = Mock(HttpServletRequest)
        peticion.getRequestURI() >> uri
        peticion.getContextPath() >> contexto

        when:
        filter.doFilterInternal(peticion, response, filterChain)

        then:
        1 * filterChain.doFilter(peticion, response)
        0 * redisTemplate._
        0 * responseWriter._

        where:
        uri                                       | contexto
        "/actuator/health"                        | ""
        "/actuator"                               | ""
        "/securityapi/actuator/health/liveness"   | "/securityapi"
        "/api/actuator/health/readiness"          | "/api"
    }

    def "una ruta que solo empieza por actuator sin ser actuator (#uri) sigue limitada"() {
        given:
        def peticion = Mock(HttpServletRequest)
        peticion.getRequestURI() >> uri
        peticion.getContextPath() >> ""
        peticion.getRemoteAddr() >> IP
        valueOperations.increment(_ as String) >> 1L

        when:
        filter.doFilterInternal(peticion, response, filterChain)

        then:
        1 * valueOperations.increment("ratelimit:test-service:" + IP) >> 1L
        1 * filterChain.doFilter(peticion, response)

        where:
        uri << ["/actuatorx", "/auth/actuator/health"]
    }

    def "si Redis no responde, actuator responde igual (la liveness no depende de Redis)"() {
        given:
        def peticion = Mock(HttpServletRequest)
        peticion.getRequestURI() >> "/securityapi/actuator/health/liveness"
        peticion.getContextPath() >> "/securityapi"
        redisTemplate.opsForValue() >> { throw new IllegalStateException("Unable to connect to Redis") }

        when:
        filter.doFilterInternal(peticion, response, filterChain)

        then:
        noExceptionThrown()
        1 * filterChain.doFilter(peticion, response)
    }

    def "Redis falla: la petición pasa sin límite (J-21) y no se escribe 429"() {
        given:
        request.getRequestURI() >> "/api/recurso"
        valueOperations.increment(_ as String) >> { throw new IllegalStateException("Redis caído") }

        when:
        filter.doFilterInternal(request, response, filterChain)

        then:
        noExceptionThrown()
        1 * filterChain.doFilter(request, response)
        0 * responseWriter.writeBody(_, _)
    }

    def "Redis colgado: la petición pasa cuando vence el tiempo máximo, no a los 60 s de Lettuce"() {
        given:
        def suelta = new CountDownLatch(1)
        def corto = new CortocircuitoRedis("rate-limit-lento", Duration.ofMillis(100), 5, Duration.ofSeconds(10),
                Duration.ofSeconds(5), new RelojMutable())
        def lento = new RateLimitFilter(redisTemplate, "test-service", true, MAX_REQUESTS, WINDOW_SECONDS, responseWriter, corto)
        request.getRequestURI() >> "/api/recurso"
        valueOperations.increment(_ as String) >> { suelta.await(10, TimeUnit.SECONDS); 1L }

        when:
        long inicio = System.nanoTime()
        lento.doFilterInternal(request, response, filterChain)
        long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - inicio)

        then:
        1 * filterChain.doFilter(request, response)
        ms < 2_000

        cleanup:
        suelta.countDown()
        corto.close()
    }

    def "con el cortocircuito abierto no consulta Redis"() {
        given:
        request.getRequestURI() >> "/api/recurso"
        valueOperations.increment(_ as String) >> { throw new IllegalStateException("Redis caído") }
        2.times { filter.doFilterInternal(request, response, Mock(FilterChain)) }

        when:
        filter.doFilterInternal(request, response, filterChain)

        then:
        0 * valueOperations.increment(_)
        1 * filterChain.doFilter(request, response)
        cortocircuito.estaAbierto()
    }

    def "el constructor de 0.6.x sigue disponible y usa el cortocircuito por defecto"() {
        given:
        def anterior = new RateLimitFilter(redisTemplate, "test-service", true, MAX_REQUESTS, WINDOW_SECONDS, responseWriter)
        request.getRequestURI() >> "/api/recurso"
        valueOperations.increment(_ as String) >> 1L

        when:
        anterior.doFilterInternal(request, response, filterChain)

        then:
        1 * filterChain.doFilter(request, response)
    }
}
