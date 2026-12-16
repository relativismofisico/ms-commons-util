package com.factoring.commons.revocacion;

/**
 * Nombres compartidos por el emisor de cortes (ms-security-util) y los servicios que los aplican: claims del token,
 * claves de Redis, topic, tipo de evento, códigos de error y atributos de la petición. Cambiar uno de estos valores
 * rompe el contrato entre servicios: van todos aquí para que no se escriban dos veces.
 */
public final class RevocacionConstantes {

    /** Claim con el id del usuario ({@code user.ide_user}) en los tokens de acceso y de refresh. */
    public static final String CLAIM_UID = "uid";

    /** Claim que marca un token de actuación en nombre de otro (valor {@value #ACT_ASESOR} para el act-as del asesor). */
    public static final String CLAIM_ACT = "act";

    /** Valor de {@link #CLAIM_ACT} en el token del usuario sombra del asesor. */
    public static final String ACT_ASESOR = "asesor";

    /** Claim con el id del usuario real del asesor en el token de su usuario sombra. */
    public static final String CLAIM_UID_ASESOR = "uid_asesor";

    /** Prefijo de la clave del corte por usuario: {@code revocacion:corte:<uid>} → milisegundos del corte. */
    public static final String PREFIJO_CLAVE_CORTE = "revocacion:corte:";

    /** ZSET con todos los cortes vigentes: member {@code <uid>}, score {@code <corteMs>}. */
    public static final String CLAVE_INDICE_CORTES = "revocacion:cortes";

    /** Topic por defecto de la difusión de cortes. */
    public static final String TOPIC_POR_DEFECTO = "seguridad.sesion-revocada";

    /** Nombre del tipo de evento en el outbox (cabecera {@code tipo} y campo {@code tipo} del sobre). */
    public static final String TIPO_EVENTO = "SESION_REVOCADA";

    /** Código del 401 de un token anterior al corte de su usuario (o de un token de usuario sin {@code uid}). */
    public static final String CODIGO_SESION_REVOCADA = "SESION_REVOCADA";

    /** Código del 503 de una escritura que llega antes de la primera sincronización, sin Redis (J-20). */
    public static final String CODIGO_SIN_SINCRONIZAR = "REVOCACION_SIN_SINCRONIZAR";

    /**
     * Atributo de la petición con el {@code iat} (segundos) de un token de usuario ya validado. Lo pone el filtro JWT
     * del servicio solo para tokens de usuario; su ausencia significa «no es un token de usuario» y no se revisa.
     */
    public static final String ATRIBUTO_IAT = "com.factoring.commons.revocacion.iat";

    /** Atributo de la petición con el {@code uid} ({@link Long}) del token de usuario; ausente si el token no lo trae. */
    public static final String ATRIBUTO_UID = "com.factoring.commons.revocacion.uid";

    private RevocacionConstantes() {
    }

    /**
     * Clave del corte de un usuario.
     *
     * @param uid id del usuario
     * @return {@code revocacion:corte:<uid>}
     */
    public static String claveCorte(final long uid) {
        return PREFIJO_CLAVE_CORTE + uid;
    }
}
