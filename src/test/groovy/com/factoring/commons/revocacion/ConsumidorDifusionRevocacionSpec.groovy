package com.factoring.commons.revocacion

import com.factoring.commons.outbox.EventoOutbox
import com.factoring.commons.outbox.OutboxJson
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.clients.consumer.OffsetResetStrategy
import org.apache.kafka.common.PartitionInfo
import org.apache.kafka.common.TopicPartition
import spock.lang.Specification

import java.time.Duration
import java.time.Instant

class ConsumidorDifusionRevocacionSpec extends Specification {

    static final String TOPIC = RevocacionConstantes.TOPIC_POR_DEFECTO
    static final TopicPartition P0 = new TopicPartition(TOPIC, 0)

    RevocacionSesiones revocacion = Mock()

    ConsumidorDifusionRevocacion consumidor(Closure<MockConsumer<String, String>> fabrica) {
        new ConsumidorDifusionRevocacion(fabrica as java.util.function.Supplier, TOPIC, revocacion,
                Duration.ofMillis(50), Duration.ofMillis(100))
    }

    static String sobre(long uid, long corteMs, String tipo = RevocacionConstantes.TIPO_EVENTO) {
        def evento = new EventoOutbox<SesionRevocada>("ev-" + uid, tipo, 1, "ms-security-util", Instant.parse("2026-12-16T20:00:00Z"),
                null, String.valueOf(uid), new SesionRevocada(uid, corteMs, MotivoRevocacion.DESACTIVADO,
                Instant.parse("2026-12-16T20:00:00Z")))
        OutboxJson.mapper().writeValueAsString(evento)
    }

    def "aplica el sobre del outbox de security (el mismo JSON que escribe OutboxJson)"() {
        expect:
        consumidor { null }.aplicar(sobre(7L, 1_000L))
    }

    def "aplicar: qué se aplica y qué se descarta"() {
        given:
        def c = consumidor { null }

        when:
        def aplicado = c.aplicar(valor)

        then:
        aplicado == esperado
        llamadas * revocacion.aplicarCorte(7L, 1_000L)

        where:
        valor                                         | esperado | llamadas
        sobre(7L, 1_000L)                             | true     | 1
        sobre(7L, 1_000L, "OTRO_TIPO")                | false    | 0
        '{"uid":7,"corteMs":1000}'                    | true     | 1
        '{"tipo":"SESION_REVOCADA","payload":{"uid":7}}' | false | 0
        '{"uid":"siete","corteMs":1000}'              | false    | 0
        'no es json'                                  | false    | 0
        null                                          | false    | 0
    }

    def "arranque: registra los offsets finales, sincroniza y aplica solo lo llegado desde esos offsets"() {
        given:
        def mock = new MockConsumer<String, String>(OffsetResetStrategy.NONE)
        mock.updatePartitions(TOPIC, [new PartitionInfo(TOPIC, 0, null, null, null)])
        mock.updateEndOffsets([(P0): 2L])
        def orden = []
        revocacion.sincronizar() >> {
            orden << "sincronizar"
            // Un corte publicado DURANTE la carga (offset 2) no se pierde: el consumidor busca el offset final registrado antes
            mock.schedulePollTask {
                mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 2L, "8", sobre(8L, 2_000L)))
            }
            true
        }
        def c = consumidor { mock }

        when:
        c.start()
        def hasta = System.currentTimeMillis() + 5_000
        while (System.currentTimeMillis() < hasta && !c.isRunning()) {
            Thread.sleep(10)
        }
        Thread.sleep(500)
        c.stop()

        then:
        orden == ["sincronizar"]
        1 * revocacion.aplicarCorte(8L, 2_000L)
        (1.._) * revocacion.marcarDifusion(true)
        (1.._) * revocacion.marcarDifusion(false)
        !c.isRunning()
    }

    def "sin el topic: no se conecta, marca la difusión caída y reintenta hasta que se detiene"() {
        given:
        int intentos = 0
        def c = consumidor {
            intentos++
            def mock = new MockConsumer<String, String>(OffsetResetStrategy.NONE)
            mock.updatePartitions(TOPIC, [])
            mock
        }

        when:
        c.start()
        c.start()
        Thread.sleep(350)
        c.stop()
        c.stop()

        then:
        intentos >= 2
        0 * revocacion.sincronizar()
        (2.._) * revocacion.marcarDifusion(false)
    }
}
