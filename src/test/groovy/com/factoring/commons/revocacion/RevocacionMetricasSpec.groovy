package com.factoring.commons.revocacion

import com.factoring.commons.outbox.TiposDeEvento
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.springframework.data.redis.core.DefaultTypedTuple
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.data.redis.core.ZSetOperations
import spock.lang.Specification

class RevocacionMetricasSpec extends Specification {

    def "registra contadores y gauges que leen el estado de la revocación"() {
        given:
        RevocacionSesiones revocacion = Stub() {
            resultados(_) >> 3L
            sincronizada() >> true
            difusionConectada() >> false
            redisDisponible() >> true
            aperturasRedis() >> 2L
            cortesLocales() >> 4
            eventosAplicados() >> 5L
            reconciliaciones() >> 6L
            reconciliacionesFallidas() >> 1L
        }
        def registro = new SimpleMeterRegistry()

        when:
        new RevocacionMetricas(revocacion).bindTo(registro)

        then:
        registro.get(RevocacionMetricas.VERIFICACIONES).tag("resultado", "REVOCADA").functionCounter().count() == 3d
        registro.get(RevocacionMetricas.SINCRONIZADA).gauge().value() == 1d
        registro.get(RevocacionMetricas.DIFUSION).gauge().value() == 0d
        registro.get(RevocacionMetricas.REDIS_DISPONIBLE).gauge().value() == 1d
        registro.get(RevocacionMetricas.REDIS_APERTURAS).functionCounter().count() == 2d
        registro.get(RevocacionMetricas.CORTES_LOCALES).gauge().value() == 4d
        registro.get(RevocacionMetricas.EVENTOS).functionCounter().count() == 5d
        registro.get(RevocacionMetricas.RECONCILIACIONES).tag("resultado", "ok").functionCounter().count() == 6d
        registro.get(RevocacionMetricas.RECONCILIACIONES).tag("resultado", "sin_fuente").functionCounter().count() == 1d
    }

    def "el tipo de evento del outbox: nombre, versión 1, clave = uid y topic resoluble"() {
        given:
        def tipo = SesionRevocada.tipoDeEvento('${topics.sesion-revocada}')

        expect:
        tipo.nombre() == "SESION_REVOCADA"
        tipo.version() == 1
        tipo.clave().apply(new SesionRevocada(77L, 1L, MotivoRevocacion.USERNAME_LIBERADO, null)) == "77"
        TiposDeEvento.de(tipo).resolver { it.replace('${topics.sesion-revocada}', "seguridad.sesion-revocada") }
                .nombres() == ["SESION_REVOCADA"] as Set
        MotivoRevocacion.values()*.name() == ["DESACTIVADO", "USERNAME_LIBERADO", "EMPRESA_DESACTIVADA"]
    }

    def "la fuente de Redis ignora miembros que no son un uid y scores vacíos"() {
        given:
        StringRedisTemplate redis = Mock()
        ZSetOperations<String, String> zset = Mock()
        redis.opsForZSet() >> zset
        zset.rangeByScoreWithScores(_, _, _) >> ([new DefaultTypedTuple<String>(null, 1d),
                                                 new DefaultTypedTuple<String>("5", 10d),
                                                 new DefaultTypedTuple<String>("5", 20d)] as Set)

        expect:
        new RedisFuenteCortes(redis).cortesDesde(0L) == [5L: 20L]
    }
}
