package com.factoring.commons.revocacion

import jakarta.servlet.FilterChain
import org.springframework.mock.web.MockHttpServletRequest
import org.springframework.mock.web.MockHttpServletResponse
import spock.lang.Specification

class RevocacionSesionFilterSpec extends Specification {

    RevocacionSesiones revocacion = Mock()
    FilterChain cadena = Mock()
    RevocacionSesionFilter filtro = new RevocacionSesionFilter(revocacion, RevocacionResponseWriter.json())

    static MockHttpServletRequest peticion(String metodo, Object iat, Object uid) {
        def request = new MockHttpServletRequest(metodo, "/api/recurso")
        if (iat != null) {
            request.setAttribute(RevocacionConstantes.ATRIBUTO_IAT, iat)
        }
        if (uid != null) {
            request.setAttribute(RevocacionConstantes.ATRIBUTO_UID, uid)
        }
        request
    }

    def "sin iat (token de servicio, anónimo, onboarding) pasa sin revisar"() {
        given:
        def request = peticion("POST", iat, 5L)
        def response = new MockHttpServletResponse()

        when:
        filtro.doFilter(request, response, cadena)

        then:
        1 * cadena.doFilter(request, response)
        0 * revocacion._

        where:
        iat << [null, "123"]
    }

    def "token permitido sigue la cadena; GET y HEAD son lecturas, POST y DELETE escrituras"() {
        given:
        def request = peticion(metodo, 1_000L, 5)
        def response = new MockHttpServletResponse()

        when:
        filtro.doFilter(request, response, cadena)

        then:
        1 * revocacion.verificar(5L, 1_000L, escritura) >> ResultadoRevocacion.PERMITIDA
        1 * cadena.doFilter(request, response)

        where:
        metodo   | escritura
        "GET"    | false
        "head"   | false
        "OPTIONS" | false
        "POST"   | true
        "DELETE" | true
    }

    def "token cortado o sin uid: 401 SESION_REVOCADA y no sigue"() {
        given:
        def request = peticion("GET", 1_000, uid)
        def response = new MockHttpServletResponse()

        when:
        filtro.doFilter(request, response, cadena)

        then:
        1 * revocacion.verificar(uidEsperado, 1_000L, false) >> resultado
        0 * cadena._
        response.status == 401
        response.contentAsString.contains('"codigo":"SESION_REVOCADA"')
        response.contentType.startsWith("application/json")

        where:
        uid  | uidEsperado | resultado
        5L   | 5L          | ResultadoRevocacion.REVOCADA
        null | null        | ResultadoRevocacion.SIN_UID
        "x"  | null        | ResultadoRevocacion.SIN_UID
    }

    def "escritura sin sincronizar: 503 REVOCACION_SIN_SINCRONIZAR"() {
        given:
        def request = peticion("PATCH", 1_000L, 5L)
        def response = new MockHttpServletResponse()

        when:
        filtro.doFilter(request, response, cadena)

        then:
        1 * revocacion.verificar(5L, 1_000L, true) >> ResultadoRevocacion.SIN_SINCRONIZAR
        0 * cadena._
        response.status == 503
        response.contentAsString.contains('"codigo":"REVOCACION_SIN_SINCRONIZAR"')
    }

    def "código por resultado"() {
        expect:
        RevocacionResponseWriter.codigo(ResultadoRevocacion.REVOCADA) == "SESION_REVOCADA"
        RevocacionResponseWriter.codigo(ResultadoRevocacion.SIN_UID) == "SESION_REVOCADA"
        RevocacionResponseWriter.codigo(ResultadoRevocacion.SIN_SINCRONIZAR) == "REVOCACION_SIN_SINCRONIZAR"
        ResultadoRevocacion.PERMITIDA.permite()
        RevocacionConstantes.claveCorte(9L) == "revocacion:corte:9"
    }
}
