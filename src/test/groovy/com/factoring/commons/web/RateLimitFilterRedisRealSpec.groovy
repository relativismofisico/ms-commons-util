package com.factoring.commons.web

import com.factoring.commons.auditoria.outbox.KafkaDePrueba
import com.factoring.commons.redis.CortocircuitoRedis
import com.factoring.commons.redis.RelojMutable
import jakarta.servlet.FilterChain
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.springframework.data.redis.connection.RedisStandaloneConfiguration
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory
import org.springframework.data.redis.core.StringRedisTemplate
import org.testcontainers.containers.GenericContainer
import spock.lang.Shared
import spock.lang.Specification

import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * S-25: el rate limit contra un Redis real (Testcontainers). Con 0.7.0 el contador hacía INCR y, solo con la cuenta en
 * 1, EXPIRE en otra orden: una clave que quedaba sin caducidad (TTL -1) bloqueaba esa IP para siempre. No se llama
 * *IntegracionSpec a propósito: no depende de la zona horaria.
 */
class RateLimitFilterRedisRealSpec extends Specification {

    private static final long MAX = 10L
    private static final long VENTANA = 60L
    // 203.0.113.0/24: TEST-NET-3 (RFC 5737), reservado para documentación y pruebas
    private static final String IP = "203.0.113.25"
    private static final String CLAVE = "ratelimit:prueba-s25:" + IP

    @Shared
    GenericContainer<?> redisContenedor = KafkaDePrueba.nombrado(new GenericContainer<>("redis:7-alpine").withExposedPorts(6379), "redis-s25")
    @Shared
    LettuceConnectionFactory conexion
    @Shared
    StringRedisTemplate redis

    CortocircuitoRedis cortocircuito
    RateLimitFilter filtro

    def setupSpec() {
        redisContenedor.start()
        conexion = new LettuceConnectionFactory(new RedisStandaloneConfiguration(redisContenedor.host,
                redisContenedor.getMappedPort(6379)))
        conexion.afterPropertiesSet()
        conexion.start()
        redis = new StringRedisTemplate(conexion)
    }

    def cleanupSpec() {
        conexion?.destroy()
        redisContenedor?.stop()
    }

    def setup() {
        redis.delete(CLAVE)
        cortocircuito = new CortocircuitoRedis("rate-limit-s25", Duration.ofSeconds(5), 5, Duration.ofSeconds(10),
                Duration.ofSeconds(5), new RelojMutable())
        filtro = new RateLimitFilter(redis, "prueba-s25", true, MAX, VENTANA, Mock(RateLimitResponseWriter), cortocircuito)
    }

    def cleanup() {
        cortocircuito?.close()
    }

    private HttpServletRequest peticion(String ip = IP) {
        def p = Mock(HttpServletRequest)
        p.getRemoteAddr() >> ip
        p.getRequestURI() >> "/api/recurso"
        p.getContextPath() >> ""
        p
    }

    private int llamar(String ip = IP) {
        def respuesta = Mock(HttpServletResponse)
        int estado = 200
        respuesta.setStatus(_ as Integer) >> { int s -> estado = s }
        filtro.doFilterInternal(peticion(ip), respuesta, Mock(FilterChain))
        estado
    }

    def "J-71: ::1 y 127.0.0.1 comparten contador"() {
        given:
        redis.delete("ratelimit:prueba-s25:127.0.0.1")

        when:
        llamar("127.0.0.1")
        llamar("0:0:0:0:0:0:0:1")
        llamar("::1")

        then:
        redis.opsForValue().get("ratelimit:prueba-s25:127.0.0.1") == "3"
        !redis.hasKey("ratelimit:prueba-s25:::1")
        !redis.hasKey("ratelimit:prueba-s25:0:0:0:0:0:0:0:1")

        cleanup:
        redis.delete("ratelimit:prueba-s25:127.0.0.1")
    }

    def "J-71: dos IPv6 del mismo /64 comparten contador; las de otra /64 no"() {
        given:
        redis.delete(["ratelimit:prueba-s25:2001:db8:1:2::/64", "ratelimit:prueba-s25:2001:db8:1:3::/64"])

        when:
        llamar("2001:db8:1:2::a")
        llamar("2001:db8:1:2:ffff:eeee:dddd:cccc")
        llamar("2001:db8:1:3::a")

        then:
        redis.opsForValue().get("ratelimit:prueba-s25:2001:db8:1:2::/64") == "2"
        redis.opsForValue().get("ratelimit:prueba-s25:2001:db8:1:3::/64") == "1"
        redis.getExpire("ratelimit:prueba-s25:2001:db8:1:2::/64") > 0

        cleanup:
        redis.delete(["ratelimit:prueba-s25:2001:db8:1:2::/64", "ratelimit:prueba-s25:2001:db8:1:3::/64"])
    }

    def "S-25: una clave que quedó SIN caducidad (TTL -1) recupera la caducidad en la siguiente petición"() {
        given: "un contador heredado sin TTL, como los que había en DEV (registro en 169)"
        redis.opsForValue().set(CLAVE, "169")
        assert redis.getExpire(CLAVE) == -1L

        when:
        def estado = llamar()

        then: "sigue limitando mientras dure la ventana, pero ya no para siempre"
        estado == 429
        redis.opsForValue().get(CLAVE) == "170"
        def ttl = redis.getExpire(CLAVE, TimeUnit.SECONDS)
        ttl > 0 && ttl <= VENTANA
    }

    def "la primera petición de la ventana crea el contador con caducidad"() {
        when:
        def estado = llamar()

        then:
        estado == 200
        redis.opsForValue().get(CLAVE) == "1"
        def ttl = redis.getExpire(CLAVE, TimeUnit.SECONDS)
        ttl > 0 && ttl <= VENTANA
    }

    def "las peticiones siguientes no alargan la ventana (la caducidad no se reinicia)"() {
        given: "un contador vivo al que le quedan 20 s"
        redis.opsForValue().set(CLAVE, "3", Duration.ofSeconds(20))

        when:
        llamar()

        then:
        redis.opsForValue().get(CLAVE) == "4"
        redis.getExpire(CLAVE, TimeUnit.SECONDS) <= 20
    }

    def "al pasar el máximo responde 429 y la clave conserva la caducidad"() {
        when:
        def estados = (1..MAX + 1).collect { llamar() }

        then:
        estados.take(MAX as int).every { it == 200 }
        estados.last() == 429
        redis.getExpire(CLAVE, TimeUnit.SECONDS) > 0
    }

    def "50 peticiones concurrentes: la cuenta es exacta y la clave queda con caducidad"() {
        given:
        def grande = new RateLimitFilter(redis, "prueba-s25", true, 1000L, VENTANA, Mock(RateLimitResponseWriter), cortocircuito)
        def pool = Executors.newFixedThreadPool(10)
        def salida = new CountDownLatch(1)

        when:
        50.times {
            pool.submit {
                salida.await()
                grande.doFilterInternal(peticion(), Mock(HttpServletResponse), Mock(FilterChain))
            }
        }
        salida.countDown()
        pool.shutdown()
        pool.awaitTermination(30, TimeUnit.SECONDS)

        then:
        redis.opsForValue().get(CLAVE) == "50"
        redis.getExpire(CLAVE, TimeUnit.SECONDS) > 0
    }
}
