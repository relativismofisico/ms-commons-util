package com.factoring.commons.revocacion

import spock.lang.Specification

class CopiaLocalCortesSpec extends Specification {

    def "guarda el segundo del corte y se queda con el mayor, en cualquier orden"() {
        given:
        def copia = new CopiaLocalCortes()

        when:
        copia.aplicar(1L, 5_999L)
        copia.aplicar(1L, 3_000L)
        copia.aplicar(2L, 7_000L)

        then:
        copia.corteSegundos(1L) == 5L
        copia.corteSegundos(2L) == 7L
        copia.corteSegundos(3L) == null
        copia.tamano() == 2
    }

    def "un corte negativo se redondea hacia abajo"() {
        given:
        def copia = new CopiaLocalCortes()

        when:
        copia.aplicar(1L, -1L)

        then:
        copia.corteSegundos(1L) == -1L
    }

    def "la purga borra solo los cortes anteriores al límite"() {
        given:
        def copia = new CopiaLocalCortes()
        copia.aplicar(1L, 1_000L)
        copia.aplicar(2L, 5_000L)
        copia.aplicar(3L, 9_000L)

        when:
        def borrados = copia.purgarAnteriores(5L)

        then:
        borrados == 1
        copia.corteSegundos(1L) == null
        copia.corteSegundos(2L) == 5L
        copia.tamano() == 2
    }
}
