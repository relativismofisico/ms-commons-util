package com.factoring.commons.revocacion;

import java.util.HashMap;
import java.util.Map;
import javax.sql.DataSource;

import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Cortes vigentes desde la base compartida: la columna {@code user.revocado_hasta_ms} que escribe security
 * (migración V15). Solo lectura. Para los servicios que comparten {@code dbcompany}; los que no tienen MySQL usan otra
 * {@link FuenteCortesRespaldo}.
 */
public class JdbcFuenteCortes implements FuenteCortesRespaldo {

    /** Consulta de los cortes vigentes. Tabla y columnas son las de security; no dependen de configuración. */
    static final String CONSULTA =
            "SELECT ide_user, revocado_hasta_ms FROM `user` WHERE revocado_hasta_ms IS NOT NULL AND revocado_hasta_ms >= ?";

    private final JdbcTemplate jdbc;

    /**
     * @param dataSource DataSource del servicio (base compartida con security)
     */
    public JdbcFuenteCortes(final DataSource dataSource) {
        this.jdbc = new JdbcTemplate(dataSource);
    }

    @Override
    public Map<Long, Long> cortesDesde(final long desdeMs) {
        final Map<Long, Long> cortes = new HashMap<>();
        jdbc.query(CONSULTA, fila -> {
            cortes.merge(fila.getLong(1), fila.getLong(2), Math::max);
        }, desdeMs);
        return cortes;
    }
}
