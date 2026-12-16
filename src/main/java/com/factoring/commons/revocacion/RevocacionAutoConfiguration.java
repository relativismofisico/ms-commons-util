package com.factoring.commons.revocacion;

import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import javax.sql.DataSource;

import com.factoring.commons.redis.CortocircuitoRedis;
import io.micrometer.core.instrument.binder.MeterBinder;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Revocación de sesiones (S-12, {@code revocacion.enabled=true}; por defecto apagada). Registra:
 * <ul>
 *   <li>{@link RevocacionSesiones} con su cortocircuito de Redis y el {@link PlanificadorRevocacion} (carga inicial y
 *       reconciliación);</li>
 *   <li>{@link ConsumidorDifusionRevocacion} si el servicio tiene spring-kafka ({@code revocacion.difusion.enabled},
 *       por defecto sí);</li>
 *   <li>{@link JdbcFuenteCortes} como respaldo con {@code revocacion.respaldo-jdbc.enabled=true};</li>
 *   <li>{@link EscritorCortesRedis} con {@code revocacion.escritor.enabled=true} (solo security);</li>
 *   <li>{@link RevocacionMetricas} si el servicio tiene Micrometer.</li>
 * </ul>
 * El filtro ({@link RevocacionSesionFilter}) no se registra: lo agrega cada servicio después de su filtro JWT.
 */
@Slf4j
@AutoConfiguration(afterName = {
        "org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration",
        "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration",
        "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration"})
@ConditionalOnClass(StringRedisTemplate.class)
@ConditionalOnProperty(prefix = RevocacionProperties.PREFIJO, name = "enabled", havingValue = "true")
@EnableConfigurationProperties(RevocacionProperties.class)
public class RevocacionAutoConfiguration {

    private static final Clock RELOJ = Clock.systemUTC();

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(name = "cortocircuitoRevocacion")
    CortocircuitoRedis cortocircuitoRevocacion(final RevocacionProperties propiedades) {
        final RevocacionProperties.Cortocircuito c = propiedades.getCortocircuito();
        return new CortocircuitoRedis("revocacion", c.getTimeout(), c.getFallosParaAbrir(), c.getVentana(), c.getPausa(),
                RELOJ);
    }

    @Bean
    @ConditionalOnMissingBean
    RevocacionSesiones revocacionSesiones(final StringRedisTemplate redis, final RevocacionProperties propiedades,
            final CortocircuitoRedis cortocircuitoRevocacion, final ObjectProvider<FuenteCortesRespaldo> respaldo) {
        return new RevocacionSesiones(redis, cortocircuitoRevocacion, respaldo.getIfUnique(), propiedades.getVidaMaxima(),
                RELOJ);
    }

    @Bean
    PlanificadorRevocacion planificadorRevocacion(final RevocacionSesiones revocacion,
            final RevocacionProperties propiedades) {
        return new PlanificadorRevocacion(revocacion, propiedades.getReconciliacion());
    }

    /** Difusión por Kafka, si el servicio tiene spring-kafka. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(KafkaConsumer.class)
    @ConditionalOnBean(KafkaProperties.class)
    @ConditionalOnProperty(prefix = RevocacionProperties.PREFIJO, name = "difusion.enabled", havingValue = "true",
            matchIfMissing = true)
    static class Difusion {

        @Bean
        ConsumidorDifusionRevocacion consumidorDifusionRevocacion(final KafkaProperties kafka,
                final ObjectProvider<SslBundles> sslBundles, final RevocacionSesiones revocacion,
                final RevocacionProperties propiedades,
                @Value("${spring.application.name:servicio}") final String servicio) {
            final Map<String, Object> base = kafka.buildConsumerProperties(sslBundles.getIfAvailable());
            final Map<String, Object> config = configuracionConsumidor(base, servicio);
            final RevocacionProperties.Difusion difusion = propiedades.getDifusion();
            return new ConsumidorDifusionRevocacion(() -> new KafkaConsumer<>(config), propiedades.getTopic(),
                    revocacion, difusion.getEspera(), difusion.getReintento());
        }
    }

    /**
     * Configuración del consumidor de difusión a partir de la del servicio: sin grupo (se usa {@code assign}), sin
     * commit de offsets y con claves y valores String.
     *
     * @param base     propiedades de consumidor del servicio
     * @param servicio {@code spring.application.name}
     * @return la configuración
     */
    static Map<String, Object> configuracionConsumidor(final Map<String, Object> base, final String servicio) {
        final Map<String, Object> config = new HashMap<>(base);
        config.remove(ConsumerConfig.GROUP_ID_CONFIG);
        config.remove(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.CLIENT_ID_CONFIG, "revocacion-" + servicio);
        return config;
    }

    /** Respaldo desde la base compartida. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(JdbcTemplate.class)
    @ConditionalOnBean(DataSource.class)
    @ConditionalOnProperty(prefix = RevocacionProperties.PREFIJO, name = "respaldo-jdbc.enabled", havingValue = "true")
    static class RespaldoJdbc {

        @Bean
        @ConditionalOnMissingBean(FuenteCortesRespaldo.class)
        JdbcFuenteCortes jdbcFuenteCortes(final DataSource dataSource) {
            return new JdbcFuenteCortes(dataSource);
        }
    }

    /** Escritura de cortes: solo ms-security-util. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = RevocacionProperties.PREFIJO, name = "escritor.enabled", havingValue = "true")
    static class Escritor {

        @Bean
        @ConditionalOnMissingBean
        EscritorCortesRedis escritorCortesRedis(final StringRedisTemplate redis,
                final CortocircuitoRedis cortocircuitoRevocacion, final RevocacionProperties propiedades) {
            return new EscritorCortesRedis(redis, cortocircuitoRevocacion, propiedades.getVidaMaxima(), RELOJ);
        }
    }

    /** Métricas, si el servicio tiene Micrometer. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(MeterBinder.class)
    static class ConMicrometer {

        @Bean
        RevocacionMetricas revocacionMetricas(final RevocacionSesiones revocacion) {
            return new RevocacionMetricas(revocacion);
        }
    }
}
