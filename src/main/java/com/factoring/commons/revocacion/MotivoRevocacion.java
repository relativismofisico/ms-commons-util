package com.factoring.commons.revocacion;

/** Por qué se cortaron las sesiones de un usuario. Viaja en el evento; los servicios que aplican el corte no lo usan. */
public enum MotivoRevocacion {

    /** El usuario se desactivó (o se desactivó el operador de la empresa de un usuario sombra, J-23). */
    DESACTIVADO,

    /** El nombre de usuario se liberó y puede quedar en manos de otra persona. */
    USERNAME_LIBERADO,

    /** La empresa del usuario se desactivó o expiró (S-13, a futuro). */
    EMPRESA_DESACTIVADA
}
