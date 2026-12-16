package com.factoring.commons.revocacion;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import com.factoring.commons.outbox.OutboxJson;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.context.SmartLifecycle;

/**
 * Consumidor de DIFUSIÓN del topic de cortes: cada instancia de cada servicio recibe todos los eventos. Sin grupo de
 * consumo ({@code assign} sobre todas las particiones), así no se acumulan grupos efímeros y ningún evento se reparte
 * entre instancias.
 *
 * <p>Orden de arranque (diseño D+, corrida 3; sin {@code seekToEnd}):</p>
 * <ol>
 *   <li>registra los offsets finales de cada partición ANTES de cargar nada;</li>
 *   <li>carga el estado inicial ({@link RevocacionSesiones#sincronizar()}: Redis o respaldo);</li>
 *   <li>{@code seek} a los offsets del paso 1 y aplica lo llegado desde ahí: un corte publicado durante la carga no se
 *       pierde, y uno que ya estaba en la carga no cambia nada (el corte es un máximo).</li>
 * </ol>
 *
 * <p>Si el broker no está, reintenta cada {@code reintento} sin detener el servicio: mientras tanto rigen Redis por
 * petición y la reconciliación periódica.</p>
 */
@Slf4j
public class ConsumidorDifusionRevocacion implements SmartLifecycle, Runnable {

    private static final long ESPERA_CIERRE_MS = 5000;

    private final Supplier<Consumer<String, String>> fabrica;
    private final String topic;
    private final RevocacionSesiones revocacion;
    private final Duration espera;
    private final Duration reintento;
    private final AtomicBoolean corriendo = new AtomicBoolean();
    private final AtomicReference<Consumer<String, String>> actual = new AtomicReference<>();
    private Thread hilo;

    /**
     * @param fabrica    crea un consumidor Kafka (sin {@code group.id}, claves y valores String)
     * @param topic      topic de cortes
     * @param revocacion componente de revocación
     * @param espera     tiempo de cada {@code poll}
     * @param reintento  pausa antes de reconectar tras un error
     */
    public ConsumidorDifusionRevocacion(final Supplier<Consumer<String, String>> fabrica, final String topic,
            final RevocacionSesiones revocacion, final Duration espera, final Duration reintento) {
        this.fabrica = fabrica;
        this.topic = topic;
        this.revocacion = revocacion;
        this.espera = espera;
        this.reintento = reintento;
    }

    @Override
    public void run() {
        while (corriendo.get()) {
            try (Consumer<String, String> consumidor = fabrica.get()) {
                actual.set(consumidor);
                consumir(consumidor);
            } catch (WakeupException e) {
                log.debug("[REVOCACION] consumidor de difusión despertado para cerrar");
            } catch (RuntimeException e) {
                log.warn("[REVOCACION] difusión de cortes sin conexión ({}): reintento en {} ms",
                        e.getClass().getSimpleName(), reintento.toMillis());
            } finally {
                actual.set(null);
                revocacion.marcarDifusion(false);
            }
            dormir();
        }
    }

    private void consumir(final Consumer<String, String> consumidor) {
        final List<TopicPartition> particiones = particiones(consumidor);
        final Map<TopicPartition, Long> finales = consumidor.endOffsets(particiones);
        consumidor.assign(particiones);
        revocacion.sincronizar();
        finales.forEach(consumidor::seek);
        revocacion.marcarDifusion(true);
        log.info("[REVOCACION] difusión de cortes conectada: {} particiones de {}", particiones.size(), topic);
        while (corriendo.get()) {
            for (final ConsumerRecord<String, String> registro : consumidor.poll(espera)) {
                aplicar(registro.value());
            }
        }
    }

    private List<TopicPartition> particiones(final Consumer<String, String> consumidor) {
        final List<PartitionInfo> info = consumidor.partitionsFor(topic, espera);
        if (info == null || info.isEmpty()) {
            throw new IllegalStateException("el topic " + topic + " no existe todavía");
        }
        final List<TopicPartition> particiones = new ArrayList<>(info.size());
        for (final PartitionInfo particion : info) {
            particiones.add(new TopicPartition(particion.topic(), particion.partition()));
        }
        return particiones;
    }

    /**
     * Aplica un mensaje del topic: el sobre del outbox ({@code tipo} y {@code payload}) o, si el tipo se declaró
     * compatible con {@code JsonSerializer}, el payload solo. Un mensaje que no se entiende se descarta con un aviso
     * (la reconciliación lo cubre).
     *
     * @param valor valor del mensaje
     * @return {@code true} si se aplicó un corte
     */
    boolean aplicar(final String valor) {
        if (valor == null) {
            return false;
        }
        try {
            final JsonNode raiz = OutboxJson.mapper().readTree(valor);
            JsonNode payload = raiz;
            if (raiz.has("payload")) {
                if (!RevocacionConstantes.TIPO_EVENTO.equals(raiz.path("tipo").asText())) {
                    return false;
                }
                payload = raiz.get("payload");
            }
            final JsonNode uid = payload.path("uid");
            final JsonNode corte = payload.path("corteMs");
            if (!uid.canConvertToLong() || !corte.canConvertToLong()) {
                log.warn("[REVOCACION] evento de corte sin uid o corteMs: descartado");
                return false;
            }
            revocacion.aplicarCorte(uid.asLong(), corte.asLong());
            return true;
        } catch (JsonProcessingException e) {
            log.warn("[REVOCACION] evento de corte ilegible: descartado");
            return false;
        }
    }

    private void dormir() {
        if (!corriendo.get()) {
            return;
        }
        try {
            Thread.sleep(reintento.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            corriendo.set(false);
        }
    }

    @Override
    public synchronized void start() {
        if (hilo != null) {
            return;
        }
        corriendo.set(true);
        hilo = new Thread(this, "revocacion-difusion");
        hilo.setDaemon(true);
        hilo.start();
    }

    @Override
    public synchronized void stop() {
        if (hilo == null) {
            return;
        }
        corriendo.set(false);
        final Consumer<String, String> consumidor = actual.get();
        if (consumidor != null) {
            consumidor.wakeup();
        }
        hilo.interrupt();
        try {
            hilo.join(ESPERA_CIERRE_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        hilo = null;
    }

    @Override
    public synchronized boolean isRunning() {
        return hilo != null;
    }
}
