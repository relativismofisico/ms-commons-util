package com.factoring.commons.revocacion

import com.factoring.commons.redis.CortocircuitoRedis
import com.factoring.commons.redis.RelojMutable
import org.springframework.data.redis.core.DefaultTypedTuple
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.data.redis.core.ValueOperations
import org.springframework.data.redis.core.ZSetOperations
import spock.lang.Specification

import java.time.Duration

class RevocacionSesionesSpec extends Specification {

    static final long UID = 42L
    static final long CORTE_MS = 1_765_000_000_500L
    static final long CORTE_S = 1_765_000_000L

    RelojMutable reloj = new RelojMutable(CORTE_MS + 60_000)
    StringRedisTemplate redis = Mock()
    ValueOperations<String, String> valores = Mock()
    ZSetOperations<String, String> zset = Mock()
    CortocircuitoRedis cortocircuito = new CortocircuitoRedis("prueba", Duration.ofSeconds(5), 2, Duration.ofSeconds(10),
            Duration.ofSeconds(30), reloj)

    def setup() {
        redis.opsForValue() >> valores
        redis.opsForZSet() >> zset
    }

    def cleanup() {
        cortocircuito.close()
    }

    RevocacionSesiones revocacion(FuenteCortesRespaldo respaldo = null) {
        new RevocacionSesiones(redis, cortocircuito, respaldo, Duration.ofHours(25), reloj)
    }

    def "token de usuario sin uid: SIN_UID sin consultar Redis (J-18)"() {
        given:
        def r = revocacion()

        when:
        def resultado = r.verificar(null, CORTE_S + 10, false)

        then:
        resultado == ResultadoRevocacion.SIN_UID
        !resultado.permite()
        0 * valores._
        r.resultados(ResultadoRevocacion.SIN_UID) == 1
    }

    def "el corte en Redis rechaza los tokens anteriores y los del mismo segundo; los posteriores pasan"() {
        given:
        def r = revocacion()
        valores.get(RevocacionConstantes.claveCorte(UID)) >> String.valueOf(CORTE_MS)

        expect:
        r.verificar(UID, iat, false) == esperado

        where:
        iat         | esperado
        CORTE_S - 1 | ResultadoRevocacion.REVOCADA
        CORTE_S     | ResultadoRevocacion.REVOCADA
        CORTE_S + 1 | ResultadoRevocacion.PERMITIDA
    }

    def "un corte visto en Redis queda en la copia local: la siguiente decisión no consulta Redis"() {
        given:
        def r = revocacion()

        when:
        def primera = r.verificar(UID, CORTE_S - 5, false)
        def segunda = r.verificar(UID, CORTE_S - 5, false)

        then:
        1 * valores.get(RevocacionConstantes.claveCorte(UID)) >> String.valueOf(CORTE_MS)
        primera == ResultadoRevocacion.REVOCADA
        segunda == ResultadoRevocacion.REVOCADA
        r.cortesLocales() == 1
    }

    def "sin corte en Redis, o con un valor que no es un número, la petición pasa"() {
        given:
        def r = revocacion()
        valores.get(_) >> valor

        expect:
        r.verificar(UID, CORTE_S, true) == ResultadoRevocacion.PERMITIDA

        where:
        valor << [null, "no-numero"]
    }

    def "Redis caído antes de sincronizar: las escrituras 503, las lecturas pasan (J-20)"() {
        given:
        def r = revocacion()
        valores.get(_) >> { throw new IllegalStateException("caído") }

        expect:
        r.verificar(UID, CORTE_S, true) == ResultadoRevocacion.SIN_SINCRONIZAR
        r.verificar(UID, CORTE_S, false) == ResultadoRevocacion.PERMITIDA
    }

    def "Redis caído después de sincronizar: decide con la copia local"() {
        given:
        FuenteCortesRespaldo respaldo = { desde -> [(UID): CORTE_MS] } as FuenteCortesRespaldo
        def r = revocacion(respaldo)
        zset.rangeByScoreWithScores(_, _, _) >> { throw new IllegalStateException("caído") }
        valores.get(_) >> { throw new IllegalStateException("caído") }

        when:
        def sincronizo = r.sincronizar()

        then:
        sincronizo
        r.sincronizada()
        r.verificar(UID, CORTE_S, true) == ResultadoRevocacion.REVOCADA
        r.verificar(7L, CORTE_S, true) == ResultadoRevocacion.PERMITIDA
    }

    def "sincronizar carga el índice de Redis desde ahora menos la vida máxima y purga lo viejo"() {
        given:
        def r = revocacion()
        long desde = reloj.millis() - Duration.ofHours(25).toMillis()
        r.aplicarCorte(99L, desde - 5_000)

        when:
        def ok = r.sincronizar()

        then:
        1 * zset.rangeByScoreWithScores(RevocacionConstantes.CLAVE_INDICE_CORTES, desde as double, Double.POSITIVE_INFINITY) >>
                ([new DefaultTypedTuple<String>("42", CORTE_MS as double), new DefaultTypedTuple<String>("x", 1d),
                  new DefaultTypedTuple<String>("43", null)] as Set)
        ok
        r.sincronizada()
        r.cortesLocales() == 1
        r.reconciliaciones() == 1
        r.ultimaSincronizacionMs() == reloj.millis()
        r.verificar(UID, CORTE_S, false) == ResultadoRevocacion.REVOCADA
    }

    def "sin Redis ni respaldo no sincroniza; con un respaldo que falla tampoco"() {
        given:
        zset.rangeByScoreWithScores(_, _, _) >> { throw new IllegalStateException("caído") }

        expect:
        !revocacion(respaldo).sincronizar()

        where:
        respaldo << [null, { desde -> throw new IllegalStateException("base caída") } as FuenteCortesRespaldo,
                     { desde -> null } as FuenteCortesRespaldo]
    }

    def "una sincronización fallida después de la primera no deshace la sincronización"() {
        given:
        def r = revocacion()
        zset.rangeByScoreWithScores(_, _, _) >>> [[] as Set] >> { throw new IllegalStateException("caído") }

        when:
        r.sincronizar()
        def segunda = r.sincronizar()

        then:
        !segunda
        r.sincronizada()
        r.reconciliacionesFallidas() == 1
    }

    def "Redis devuelve null en el índice: sincroniza con cero cortes"() {
        given:
        def r = revocacion()
        zset.rangeByScoreWithScores(_, _, _) >> null

        expect:
        r.sincronizar()
        r.cortesLocales() == 0
    }

    def "los cortes de la difusión se aplican como máximo y se cuentan"() {
        given:
        def r = revocacion()
        valores.get(_) >> null

        when:
        r.aplicarCorte(UID, CORTE_MS)
        r.aplicarCorte(UID, CORTE_MS - 10_000)

        then:
        r.eventosAplicados() == 2
        r.verificar(UID, CORTE_S, false) == ResultadoRevocacion.REVOCADA
        r.verificar(UID, CORTE_S + 1, false) == ResultadoRevocacion.PERMITIDA
    }

    def "estado de la difusión y del cortocircuito, para métricas y la alerta de degradación"() {
        given:
        def r = revocacion()
        zset.rangeByScoreWithScores(_, _, _) >> { throw new IllegalStateException("caído") }

        when: "Redis abre el cortocircuito y Kafka no está: [REVOCACION-DEGRADADA]"
        r.marcarDifusion(false)
        2.times { r.sincronizar() }

        then:
        !r.redisDisponible()
        r.aperturasRedis() == 1
        !r.difusionConectada()

        when:
        r.marcarDifusion(true)

        then:
        r.difusionConectada()
    }
}
