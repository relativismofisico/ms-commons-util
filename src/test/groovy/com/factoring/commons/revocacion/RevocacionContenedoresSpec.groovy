package com.factoring.commons.revocacion

import com.factoring.commons.auditoria.outbox.KafkaDePrueba
import com.factoring.commons.outbox.EventoOutbox
import com.factoring.commons.outbox.OutboxJson
import com.factoring.commons.redis.CortocircuitoRedis
import com.factoring.commons.redis.RelojMutable
import com.zaxxer.hikari.HikariDataSource
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.data.redis.connection.RedisStandaloneConfiguration
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.jdbc.core.JdbcTemplate
import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.MySQLContainer
import spock.lang.Shared
import spock.lang.Specification

import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.concurrent.TimeUnit

/**
 * Revocación contra Redis, Kafka y MySQL reales (Testcontainers). No se llama *IntegracionSpec a propósito: no depende
 * de la zona horaria y no tiene por qué repetirse en testIntegracionBogota.
 */
class RevocacionContenedoresSpec extends Specification {

    static final Duration VIDA = Duration.ofHours(25)

    @Shared
    GenericContainer<?> redisContenedor = KafkaDePrueba.nombrado(new GenericContainer<>("redis:7-alpine").withExposedPorts(6379), "redis")

    @Shared
    MySQLContainer<?> mysql = KafkaDePrueba.nombrado(new MySQLContainer<>("mysql:8.0"), "mysql-revocacion")

    @Shared
    LettuceConnectionFactory conexion

    @Shared
    LettuceConnectionFactory conexionMuerta

    @Shared
    StringRedisTemplate redis

    @Shared
    StringRedisTemplate redisMuerto

    @Shared
    HikariDataSource dataSource

    List<AutoCloseable> cerrar = []

    def setupSpec() {
        redisContenedor.start()
        mysql.start()
        conexion = fabrica(redisContenedor.host, redisContenedor.getMappedPort(6379))
        redis = new StringRedisTemplate(conexion)
        // Un Redis que no existe: la conexión se rechaza enseguida
        conexionMuerta = fabrica("127.0.0.1", 1)
        redisMuerto = new StringRedisTemplate(conexionMuerta)
        dataSource = new HikariDataSource(jdbcUrl: mysql.jdbcUrl, username: mysql.username, password: mysql.password,
                maximumPoolSize: 2)
        new JdbcTemplate(dataSource).execute("CREATE TABLE `user` (ide_user BIGINT PRIMARY KEY, revocado_hasta_ms BIGINT NULL)")
    }

    def cleanupSpec() {
        dataSource?.close()
        conexion?.destroy()
        conexionMuerta?.destroy()
        mysql.stop()
        redisContenedor.stop()
    }

    def setup() {
        redis.execute({ c -> c.serverCommands().flushAll(); null } as org.springframework.data.redis.core.RedisCallback)
    }

    def cleanup() {
        cerrar.reverse().each { it.close() }
    }

    private static LettuceConnectionFactory fabrica(String host, int puerto) {
        def f = new LettuceConnectionFactory(new RedisStandaloneConfiguration(host, puerto))
        f.afterPropertiesSet()
        f.start()
        f
    }

    private CortocircuitoRedis cortocircuito(long timeoutMs = 2000, Clock reloj = Clock.systemUTC()) {
        def c = new CortocircuitoRedis("contenedores", Duration.ofMillis(timeoutMs), 3, Duration.ofSeconds(10), Duration.ofSeconds(5), reloj)
        cerrar << c
        c
    }

    def "el escritor guarda el máximo: repetir o bajar no retrocede el corte, y el índice lleva el mayor"() {
        given:
        def escritor = new EscritorCortesRedis(redis, cortocircuito(), VIDA, Clock.systemUTC())

        expect:
        escritor.registrar(10L, 5_000L)
        !escritor.registrar(10L, 5_000L)
        !escritor.registrar(10L, 4_000L)
        redis.opsForValue().get("revocacion:corte:10") == "5000"
        redis.opsForZSet().score("revocacion:cortes", "10") == 5_000d
        escritor.registrar(10L, 6_000L)
        redis.opsForValue().get("revocacion:corte:10") == "6000"
        redis.opsForZSet().score("revocacion:cortes", "10") == 6_000d
        redis.getExpire("revocacion:corte:10", TimeUnit.HOURS) in [24L, 25L]
    }

    def "reaseguro: solo cuenta los cortes que faltaban o eran más viejos; repetirlo no cambia nada"() {
        given:
        def escritor = new EscritorCortesRedis(redis, cortocircuito(), VIDA, Clock.systemUTC())
        escritor.registrar(1L, 9_000L)

        expect:
        escritor.reasegurar([1L: 8_000L, 2L: 7_000L]) == 1
        escritor.reasegurar([1L: 8_000L, 2L: 7_000L]) == 0
        redis.opsForValue().get("revocacion:corte:1") == "9000"
    }

    def "la limpieza del índice quita los cortes que ya no afectan a ningún token vivo"() {
        given:
        def reloj = new RelojMutable(System.currentTimeMillis())
        def escritor = new EscritorCortesRedis(redis, cortocircuito(2000, reloj), VIDA, reloj)
        escritor.registrar(1L, reloj.millis())
        escritor.registrar(2L, reloj.millis() + 3_600_000L)

        when:
        reloj.avanzar(VIDA.toMillis() + 1)
        def quitados = escritor.limpiarIndice()

        then:
        quitados == 1
        redis.opsForZSet().score("revocacion:cortes", "1") == null
        redis.opsForZSet().score("revocacion:cortes", "2") != null
    }

    def "otra instancia rechaza al instante un token anterior al corte (por Redis, sin esperar la difusión)"() {
        given:
        long corteMs = System.currentTimeMillis()
        new EscritorCortesRedis(redis, cortocircuito(), VIDA, Clock.systemUTC()).registrar(20L, corteMs)
        def otra = new RevocacionSesiones(redis, cortocircuito(), null, VIDA, Clock.systemUTC())
        long corteS = Math.floorDiv(corteMs, 1000L)

        expect:
        otra.verificar(20L, corteS - 3600, false) == ResultadoRevocacion.REVOCADA
        otra.verificar(20L, corteS, true) == ResultadoRevocacion.REVOCADA
        otra.verificar(20L, corteS + 1, true) == ResultadoRevocacion.PERMITIDA
        otra.verificar(21L, corteS - 3600, true) == ResultadoRevocacion.PERMITIDA
    }

    def "la carga inicial lee el índice de Redis real"() {
        given:
        long ahora = System.currentTimeMillis()
        def escritor = new EscritorCortesRedis(redis, cortocircuito(), VIDA, Clock.systemUTC())
        escritor.registrar(30L, ahora)
        escritor.registrar(31L, ahora - VIDA.toMillis() - 60_000)
        def instancia = new RevocacionSesiones(redisMuerto, cortocircuito(), null, VIDA, Clock.systemUTC())
        def conRedis = new RevocacionSesiones(redis, cortocircuito(), null, VIDA, Clock.systemUTC())

        expect:
        conRedis.sincronizar()
        conRedis.cortesLocales() == 1
        !instancia.sincronizar()
    }

    def "Redis colgado: la decisión llega en ~100 ms y decide con la copia local"() {
        given:
        long ahora = System.currentTimeMillis()
        def escritor = new EscritorCortesRedis(redis, cortocircuito(), VIDA, Clock.systemUTC())
        escritor.registrar(40L, ahora)
        def instancia = new RevocacionSesiones(redis, cortocircuito(100), null, VIDA, Clock.systemUTC())
        instancia.sincronizar()
        def docker = DockerClientFactory.instance().client()
        docker.pauseContainerCmd(redisContenedor.containerId).exec()

        when:
        long inicio = System.nanoTime()
        def cortado = instancia.verificar(40L, Math.floorDiv(ahora, 1000L) - 10, true)
        def otro = instancia.verificar(41L, Math.floorDiv(ahora, 1000L), true)
        long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - inicio)

        then:
        cortado == ResultadoRevocacion.REVOCADA
        otro == ResultadoRevocacion.PERMITIDA
        ms < 1_500

        cleanup:
        docker.unpauseContainerCmd(redisContenedor.containerId).exec()
    }

    def "difusión por Kafka: con Redis caído, un corte publicado llega a la copia local de otra instancia"() {
        given:
        String topic = "seguridad.sesion-revocada." + UUID.randomUUID().toString().substring(0, 8)
        String servidores = KafkaDePrueba.kafka().bootstrapServers
        AdminClient.create([(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG): servidores]).withCloseable {
            it.createTopics([new NewTopic(topic, 2, (short) 1)]).all().get(30, TimeUnit.SECONDS)
        }
        def productor = new KafkaProducer<String, String>([
                (ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)     : servidores,
                (ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG)  : StringSerializer,
                (ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG): StringSerializer])
        cerrar << productor
        long corteViejo = System.currentTimeMillis() - 60_000
        // Un evento ANTERIOR al arranque: no se re-aplica desde Kafka (lo cubre la carga inicial desde Redis o el respaldo)
        productor.send(new ProducerRecord<>(topic, "50", sobre(50L, corteViejo))).get(10, TimeUnit.SECONDS)

        def instancia = new RevocacionSesiones(redisMuerto, cortocircuito(), null, VIDA, Clock.systemUTC())
        def config = RevocacionAutoConfiguration.configuracionConsumidor([
                (ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG): servidores,
                (ConsumerConfig.GROUP_ID_CONFIG)         : "no-se-usa"], "prueba")
        def consumidor = new ConsumidorDifusionRevocacion({ new KafkaConsumer<String, String>(config) } as java.util.function.Supplier,
                topic, instancia, Duration.ofMillis(200), Duration.ofMillis(500))
        consumidor.start()
        cerrar << ({ consumidor.stop() } as AutoCloseable)
        esperar(30_000) { instancia.difusionConectada() }

        when:
        long corteMs = System.currentTimeMillis()
        productor.send(new ProducerRecord<>(topic, "51", sobre(51L, corteMs))).get(10, TimeUnit.SECONDS)
        esperar(15_000) { instancia.eventosAplicados() >= 1 }

        then:
        instancia.verificar(51L, Math.floorDiv(corteMs, 1000L), false) == ResultadoRevocacion.REVOCADA
        instancia.verificar(50L, Math.floorDiv(corteViejo, 1000L), false) == ResultadoRevocacion.PERMITIDA
        instancia.eventosAplicados() == 1
    }

    def "respaldo JDBC: con Redis caído, la carga sale de user.revocado_hasta_ms"() {
        given:
        long ahora = System.currentTimeMillis()
        def jdbc = new JdbcTemplate(dataSource)
        jdbc.update("DELETE FROM `user`")
        jdbc.batchUpdate("INSERT INTO `user` (ide_user, revocado_hasta_ms) VALUES (?, ?)", [
                [60L, ahora] as Object[], [61L, ahora - VIDA.toMillis() - 1] as Object[], [62L, null] as Object[]])
        def respaldo = new JdbcFuenteCortes(dataSource)
        def instancia = new RevocacionSesiones(redisMuerto, cortocircuito(), respaldo, VIDA, Clock.systemUTC())

        expect:
        respaldo.cortesDesde(ahora - VIDA.toMillis()) == [60L: ahora]
        instancia.sincronizar()
        instancia.verificar(60L, Math.floorDiv(ahora, 1000L), true) == ResultadoRevocacion.REVOCADA
    }

    private static String sobre(long uid, long corteMs) {
        OutboxJson.mapper().writeValueAsString(new EventoOutbox<SesionRevocada>(UUID.randomUUID().toString(),
                RevocacionConstantes.TIPO_EVENTO, 1, "ms-security-util", Instant.now(), null, String.valueOf(uid),
                new SesionRevocada(uid, corteMs, MotivoRevocacion.DESACTIVADO, Instant.now())))
    }

    private static void esperar(long ms, Closure<Boolean> condicion) {
        long hasta = System.currentTimeMillis() + ms
        while (System.currentTimeMillis() < hasta) {
            if (condicion()) {
                return
            }
            Thread.sleep(100)
        }
        assert condicion(), "no se cumplió en ${ms} ms"
    }
}
