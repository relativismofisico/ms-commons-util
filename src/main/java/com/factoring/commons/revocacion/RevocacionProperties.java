package com.factoring.commons.revocacion;

import java.time.Duration;

import com.factoring.commons.redis.CortocircuitoRedis;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Propiedades {@code revocacion.*}. Con {@code enabled=false} (por defecto) no se registra nada: subir a 0.7.0 no
 * cambia el comportamiento de un servicio hasta que lo active.
 */
@Getter
@Setter
@ConfigurationProperties(prefix = RevocacionProperties.PREFIJO)
public class RevocacionProperties {

    /** Prefijo de las propiedades. */
    public static final String PREFIJO = "revocacion";

    private static final long VIDA_MAXIMA_HORAS = 25;
    private static final long RECONCILIACION_S = 60;
    private static final long REINTENTO_S = 10;

    /** Activa la revocación de sesiones en el servicio. */
    private boolean enabled;

    /** Topic de la difusión de cortes. */
    private String topic = RevocacionConstantes.TOPIC_POR_DEFECTO;

    /**
     * Vida del token más largo en circulación más margen: TTL de los cortes y antigüedad máxima de la carga. 25 h por
     * defecto (token de 24 h); no baja de la vida del token más largo vivo (diseño D+, fases A–C).
     */
    private Duration vidaMaxima = Duration.ofHours(VIDA_MAXIMA_HORAS);

    /** Pausa entre reconciliaciones de la copia local con Redis. */
    private Duration reconciliacion = Duration.ofSeconds(RECONCILIACION_S);

    /** Cortocircuito de Redis de la revocación (J-21). */
    private final Cortocircuito cortocircuito = new Cortocircuito();

    /** Difusión por Kafka. */
    private final Difusion difusion = new Difusion();

    /** Respaldo desde la base compartida ({@code user.revocado_hasta_ms}). */
    private final Activable respaldoJdbc = new Activable();

    /** Escritura de cortes en Redis: SOLO en ms-security-util. */
    private final Activable escritor = new Activable();

    /** Propiedades del cortocircuito. */
    @Getter
    @Setter
    public static class Cortocircuito {
        /** Tiempo máximo por operación de Redis. */
        private Duration timeout = CortocircuitoRedis.TIMEOUT_POR_DEFECTO;
        /** Fallos dentro de la ventana que lo abren. */
        private int fallosParaAbrir = CortocircuitoRedis.FALLOS_PARA_ABRIR_POR_DEFECTO;
        /** Ventana en la que se cuentan los fallos. */
        private Duration ventana = CortocircuitoRedis.VENTANA_POR_DEFECTO;
        /** Tiempo abierto antes de probar otra vez. */
        private Duration pausa = CortocircuitoRedis.PAUSA_POR_DEFECTO;
    }

    /** Propiedades de la difusión. */
    @Getter
    @Setter
    public static class Difusion {
        /** Consume el topic de cortes (requiere spring-kafka). */
        private boolean enabled = true;
        /** Tiempo de cada {@code poll}. */
        private Duration espera = Duration.ofSeconds(1);
        /** Pausa antes de reconectar tras un error. */
        private Duration reintento = Duration.ofSeconds(REINTENTO_S);
    }

    /** Una pieza que se activa con {@code enabled}. */
    @Getter
    @Setter
    public static class Activable {
        /** Activa la pieza. */
        private boolean enabled;
    }
}
