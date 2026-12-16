package com.factoring.commons.revocacion;

import java.time.Instant;

import com.factoring.commons.outbox.TipoDeEvento;

/**
 * Payload del evento {@value RevocacionConstantes#TIPO_EVENTO}: el corte de las sesiones de un usuario. No lleva
 * nombre de usuario ni datos personales. Un token de ese usuario con {@code iat <= floor(corteMs / 1000)} queda
 * rechazado.
 *
 * @param uid       id del usuario ({@code user.ide_user})
 * @param corteMs   instante del corte en milisegundos, con el reloj de security (el mismo que firma el {@code iat})
 * @param motivo    por qué se cortó
 * @param emitidoEn cuándo se registró el evento
 */
public record SesionRevocada(long uid, long corteMs, MotivoRevocacion motivo, Instant emitidoEn) {

    /** Versión del esquema del payload. */
    public static final int VERSION = 1;

    /**
     * Declaración del tipo para el outbox de security. La clave Kafka es el {@code uid}: los eventos de un mismo
     * usuario salen en orden.
     *
     * @param topic topic o placeholder {@code ${...}}; normalmente {@value RevocacionConstantes#TOPIC_POR_DEFECTO}
     * @return el tipo de evento
     */
    public static TipoDeEvento<SesionRevocada> tipoDeEvento(final String topic) {
        return TipoDeEvento.de(RevocacionConstantes.TIPO_EVENTO, SesionRevocada.class)
                .version(VERSION)
                .topic(topic)
                .clave(evento -> String.valueOf(evento.uid()))
                .build();
    }
}
