package com.factoring.commons.revocacion

import com.factoring.commons.redis.CortocircuitoRedis
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.autoconfigure.kafka.KafkaProperties
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.data.redis.core.StringRedisTemplate
import spock.lang.Specification

import javax.sql.DataSource

class RevocacionAutoConfigurationSpec extends Specification {

    StringRedisTemplate redis = Mock()

    ApplicationContextRunner contexto = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(RevocacionAutoConfiguration))
            .withBean(StringRedisTemplate, { redis })
            .withPropertyValues("revocacion.difusion.espera=50ms", "revocacion.difusion.reintento=50ms")

    def "apagada por defecto: no registra nada"() {
        expect:
        contexto.run { ctx ->
            assert !ctx.containsBean("revocacionSesiones")
            assert ctx.getBeansOfType(CortocircuitoRedis).isEmpty()
        }
    }

    def "encendida: revocación, cortocircuito, planificador y métricas; sin Kafka, respaldo ni escritor"() {
        expect:
        contexto.withPropertyValues("revocacion.enabled=true").run { ctx ->
            assert ctx.getBean(RevocacionSesiones)
            assert ctx.getBean(PlanificadorRevocacion).isRunning()
            assert ctx.getBean(RevocacionMetricas)
            assert ctx.getBeansOfType(CortocircuitoRedis).size() == 1
            assert ctx.getBeansOfType(ConsumidorDifusionRevocacion).isEmpty()
            assert ctx.getBeansOfType(FuenteCortesRespaldo).isEmpty()
            assert ctx.getBeansOfType(EscritorCortesRedis).isEmpty()
        }
    }

    def "con KafkaProperties registra el consumidor de difusión, salvo que se apague"() {
        given:
        def conKafka = contexto.withBean(KafkaProperties, { new KafkaProperties(bootstrapServers: ["127.0.0.1:1"]) })

        expect:
        conKafka.withPropertyValues("revocacion.enabled=true").run { ctx ->
            assert ctx.getBean(ConsumidorDifusionRevocacion).isRunning()
        }
        conKafka.withPropertyValues("revocacion.enabled=true", "revocacion.difusion.enabled=false").run { ctx ->
            assert ctx.getBeansOfType(ConsumidorDifusionRevocacion).isEmpty()
        }
    }

    def "respaldo JDBC con DataSource y escritor solo si se activan"() {
        expect:
        contexto.withBean(DataSource, { Mock(DataSource) })
                .withPropertyValues("revocacion.enabled=true", "revocacion.respaldo-jdbc.enabled=true",
                        "revocacion.escritor.enabled=true")
                .run { ctx ->
                    assert ctx.getBean(FuenteCortesRespaldo) instanceof JdbcFuenteCortes
                    assert ctx.getBean(EscritorCortesRedis)
                }
    }

    def "la configuración del consumidor quita el grupo, apaga el commit y fuerza String"() {
        when:
        def config = RevocacionAutoConfiguration.configuracionConsumidor([
                (ConsumerConfig.GROUP_ID_CONFIG)         : "grupo-del-servicio",
                (ConsumerConfig.GROUP_INSTANCE_ID_CONFIG): "instancia",
                (ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG): "broker:9092"], "ms-prueba")

        then:
        !config.containsKey(ConsumerConfig.GROUP_ID_CONFIG)
        !config.containsKey(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG)
        config[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] == false
        config[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG] == StringDeserializer
        config[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG] == StringDeserializer
        config[ConsumerConfig.CLIENT_ID_CONFIG] == "revocacion-ms-prueba"
        config[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG] == "broker:9092"
    }

    def "propiedades por defecto"() {
        given:
        def p = new RevocacionProperties()

        expect:
        !p.enabled
        p.topic == "seguridad.sesion-revocada"
        p.vidaMaxima.toHours() == 25
        p.reconciliacion.seconds == 60
        p.cortocircuito.timeout.toMillis() == 100
        p.cortocircuito.fallosParaAbrir == 5
        p.cortocircuito.ventana.seconds == 10
        p.cortocircuito.pausa.seconds == 5
        p.difusion.enabled
        p.difusion.espera.seconds == 1
        p.difusion.reintento.seconds == 10
        !p.respaldoJdbc.enabled
        !p.escritor.enabled
    }

    def "el planificador se detiene y se puede volver a detener"() {
        given:
        def revocacion = Mock(RevocacionSesiones)
        def planificador = new PlanificadorRevocacion(revocacion, java.time.Duration.ofMillis(20))

        when:
        planificador.start()
        planificador.start()
        Thread.sleep(150)
        planificador.stop()
        planificador.stop()

        then:
        (2.._) * revocacion.sincronizar() >> { throw new IllegalStateException("caído") } >> true
        !planificador.isRunning()
    }
}
