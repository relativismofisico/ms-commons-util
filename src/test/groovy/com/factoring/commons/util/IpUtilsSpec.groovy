package com.factoring.commons.util

import jakarta.servlet.http.HttpServletRequest
import spock.lang.Specification

/**
 * J-71: la IP sale solo de getRemoteAddr() (Tomcat ya resolvió X-Forwarded-For contra los proxies de confianza) y se
 * normaliza antes de usarla como llave de un contador. Hasta 0.7.1, obtenerIp confiaba en X-Forwarded-For y X-Real-IP
 * aunque los escribiera el cliente.
 */
class IpUtilsSpec extends Specification {

    HttpServletRequest request = Mock()

    def "obtenerIp ignora una X-Forwarded-For o X-Real-IP falsificada por el cliente y usa la IP de la conexión"() {
        given:
        request.getHeader("X-Forwarded-For") >> "198.51.100.7, 10.0.0.1"
        request.getHeader("X-Real-IP") >> "198.51.100.9"
        request.getRemoteAddr() >> "203.0.113.10"

        expect:
        IpUtils.obtenerIp(request) == "203.0.113.10"
    }

    def "obtenerIp devuelve la IP que dejó la válvula de Tomcat en remoteAddr"() {
        given:
        request.getRemoteAddr() >> "198.51.100.20"

        expect:
        IpUtils.obtenerIp(request) == "198.51.100.20"
    }

    def "::1, su forma larga y 127.0.0.1 son la misma llave (#ip)"() {
        expect:
        IpUtils.llaveContador(ip) == "127.0.0.1"

        where:
        ip << ["127.0.0.1", "::1", "0:0:0:0:0:0:0:1", "[::1]", " ::1 "]
    }

    def "dos IPv6 del mismo /64 comparten llave; otra /64 no"() {
        expect:
        IpUtils.llaveContador("2001:db8:1:2::a") == "2001:db8:1:2::/64"
        IpUtils.llaveContador("2001:0db8:0001:0002:ffff:eeee:dddd:cccc") == "2001:db8:1:2::/64"
        IpUtils.llaveContador("2001:db8:1:3::a") == "2001:db8:1:3::/64"
    }

    def "IPv4 tal cual; IPv6 con IPv4 incrustada cuenta como esa IPv4; zona y corchetes se quitan"() {
        expect:
        IpUtils.llaveContador("203.0.113.10") == "203.0.113.10"
        IpUtils.llaveContador("::ffff:198.51.100.7") == "198.51.100.7"
        IpUtils.llaveContador("fe80::1%eth0") == "fe80:0:0:0::/64"
        IpUtils.llaveContador("[2001:db8::5]") == "2001:db8:0:0::/64"
    }

    def "sin IP da '#esperado'; lo que no es un literal IP queda tal cual y nunca se resuelve por DNS"() {
        expect:
        IpUtils.llaveContador(ip) == esperado

        where:
        ip                     | esperado
        null                   | "sin-ip"
        ""                     | "sin-ip"
        "   "                  | "sin-ip"
        "unknown"              | "unknown"
        "servidor.invalid"     | "servidor.invalid"
        "999.1.1.1"            | "999.1.1.1"
        "zz:zz"                | "zz:zz"
        "2001:db8::1::2"       | "2001:db8::1::2"
    }
}
