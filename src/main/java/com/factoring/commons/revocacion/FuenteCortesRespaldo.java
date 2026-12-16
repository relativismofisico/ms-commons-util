package com.factoring.commons.revocacion;

/**
 * Fuente de cortes para cuando Redis no responde: la base compartida ({@link JdbcFuenteCortes}, con
 * {@code revocacion.respaldo-jdbc.enabled=true}) o, en los servicios sin MySQL, una implementación propia que llame al
 * endpoint interno de security con su token de servicio. Un servicio expone a lo sumo un bean de este tipo.
 */
@FunctionalInterface
public interface FuenteCortesRespaldo extends FuenteCortes {
}
