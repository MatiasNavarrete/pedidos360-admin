package com.example.admin_service.service;

import com.example.admin_service.dto.AdminEventoDto;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);
    private static final long TIMEOUT_SEG = 10;

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String bootstrapServers;
    private final String topicoAdminEventos;

    public KafkaAdminService(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            @Value("${app.kafka.topicos.admin-eventos}") String topicoAdminEventos
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.bootstrapServers = bootstrapServers;
        this.topicoAdminEventos = topicoAdminEventos;
    }

    // ===================== PRODUCTOR (ya existía) =====================

    public void publicarEventoAdmin(String evento, String recurso, Object detalle) {
        AdminEventoDto mensaje = new AdminEventoDto(evento, recurso, detalle, Instant.now());
        kafkaTemplate.send(topicoAdminEventos, recurso, mensaje)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Error enviando evento admin a Kafka [recurso={}]: {}", recurso, ex.getMessage());
                    } else if (result != null) {
                        log.info("Evento admin enviado a Kafka [topico={}, particion={}, offset={}, evento={}]",
                                topicoAdminEventos,
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset(),
                                evento);
                    }
                });
    }

    // ===================== TÓPICOS =====================

    public Set<String> listarTopicos() {
        try (AdminClient c = crearAdminClient()) {
            return new TreeSet<>(esperar(c.listTopics().names()));
        }
    }

    public Map<String, Object> describirTopico(String nombre) {
        try (AdminClient c = crearAdminClient()) {
            TopicDescription d = esperar(c.describeTopics(List.of(nombre)).allTopicNames()).get(nombre);
            ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
            Config config = esperar(c.describeConfigs(List.of(recurso)).all()).get(recurso);

            Map<String, String> configs = new TreeMap<>();
            for (ConfigEntry e : config.entries()) {
                if (!e.isDefault()) {
                    configs.put(e.name(), String.valueOf(e.value()));
                }
            }
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("nombre", d.name());
            resp.put("particiones", d.partitions().size());
            resp.put("replicas", d.partitions().get(0).replicas().size());
            resp.put("configuraciones", configs);
            return resp;
        }
    }

    /** Se mantiene la firma original (retentionMs opcional). */
    public void crearTopico(String nombre, int particiones, short replicacion, String retentionMs) {
        Map<String, String> configs = new TreeMap<>();
        if (retentionMs != null && !retentionMs.isBlank()) {
            configs.put("retention.ms", retentionMs);
        }
        crearTopicoConConfiguracion(nombre, particiones, replicacion, configs);
    }

    public void crearTopicoConConfiguracion(String nombre, int particiones, short replicacion,
                                            Map<String, String> configs) {
        if (nombre == null || nombre.isBlank() || particiones < 1 || replicacion < 1) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "nombre, particiones (>=1) y replicas (>=1) son obligatorios");
        }
        try (AdminClient c = crearAdminClient()) {
            NewTopic topic = new NewTopic(nombre, particiones, replicacion);
            if (configs != null && !configs.isEmpty()) {
                topic.configs(configs);
            }
            esperar(c.createTopics(Collections.singletonList(topic)).all());
        }
        log.info("Tópico creado: {} (particiones={}, replicas={})", nombre, particiones, replicacion);
        publicarEventoAdmin("TOPICO_CREADO", nombre,
                Map.of("particiones", particiones, "replicacion", replicacion));
    }

    public void actualizarConfiguracion(String nombre, Map<String, String> configs) {
        if (configs == null || configs.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Debe indicar al menos una configuración");
        }
        try (AdminClient c = crearAdminClient()) {
            ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
            Collection<AlterConfigOp> ops = new ArrayList<>();
            configs.forEach((k, v) ->
                    ops.add(new AlterConfigOp(new ConfigEntry(k, v), AlterConfigOp.OpType.SET)));
            esperar(c.incrementalAlterConfigs(Map.of(recurso, ops)).all());
        }
        log.info("Configuración actualizada en {}: {}", nombre, configs);
        publicarEventoAdmin("TOPICO_CONFIG_ACTUALIZADA", nombre, configs);
    }

    public void aumentarParticiones(String nombre, int total) {
        try (AdminClient c = crearAdminClient()) {
            esperar(c.createPartitions(Map.of(nombre, NewPartitions.increaseTo(total))).all());
        }
        log.info("Tópico {} ahora tiene {} particiones", nombre, total);
        publicarEventoAdmin("TOPICO_PARTICIONES_AUMENTADAS", nombre, Map.of("totalParticiones", total));
    }

    public void eliminarTopico(String nombre) {
        try (AdminClient c = crearAdminClient()) {
            esperar(c.deleteTopics(List.of(nombre)).all());
        }
        log.info("Tópico eliminado: {}", nombre);
        publicarEventoAdmin("TOPICO_ELIMINADO", nombre, Map.of("topico", nombre));
    }

    // ===================== CONSUMER GROUPS =====================

    public List<String> listarGrupos() {
        try (AdminClient c = crearAdminClient()) {
            List<String> ids = new ArrayList<>();
            for (GroupListing g : esperar(c.listGroups().all())) {
                ids.add(g.groupId());
            }
            Collections.sort(ids);
            return ids;
        }
    }

    public Map<String, Object> describirGrupo(String groupId) {
        try (AdminClient c = crearAdminClient()) {
            ConsumerGroupDescription d =
                    esperar(c.describeConsumerGroups(List.of(groupId)).all()).get(groupId);

            List<Map<String, Object>> miembros = new ArrayList<>();
            d.members().forEach(m -> {
                Map<String, Object> mm = new LinkedHashMap<>();
                mm.put("memberId", m.consumerId());
                mm.put("clientId", m.clientId());
                mm.put("host", m.host());
                mm.put("particiones", m.assignment().topicPartitions().toString());
                miembros.add(mm);
            });

            Map<TopicPartition, OffsetAndMetadata> offsets =
                    esperar(c.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata());
            Map<String, Long> offsetsTxt = new TreeMap<>();
            offsets.forEach((tp, om) -> offsetsTxt.put(tp.toString(), om.offset()));

            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("groupId", d.groupId());
            resp.put("estado", String.valueOf(d.groupState()));
            resp.put("miembros", miembros);
            resp.put("offsets", offsetsTxt);
            return resp;
        }
    }

    public void eliminarGrupo(String groupId) {
        try (AdminClient c = crearAdminClient()) {
            esperar(c.deleteConsumerGroups(List.of(groupId)).all());
        }
        log.info("Consumer group eliminado: {}", groupId);
        publicarEventoAdmin("GRUPO_ELIMINADO", groupId, Map.of("grupo", groupId));
    }

    // ===================== UTILIDADES =====================

    private AdminClient crearAdminClient() {
        return AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
    }

    private <T> T esperar(KafkaFuture<T> future) {
        try {
            return future.get(TIMEOUT_SEG, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Operación interrumpida");
        } catch (java.util.concurrent.TimeoutException e) {
            throw new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT, "Kafka no respondió a tiempo");
        } catch (ExecutionException e) {
            Throwable c = e.getCause();
            log.error("Error en operación de Kafka Admin: {}", c.getMessage());
            if (c instanceof TopicExistsException || c instanceof GroupNotEmptyException) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, c.getMessage());
            }
            if (c instanceof UnknownTopicOrPartitionException || c instanceof GroupIdNotFoundException) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, c.getMessage());
            }
            if (c instanceof InvalidTopicException || c instanceof InvalidConfigurationException
                    || c instanceof InvalidPartitionsException || c instanceof InvalidReplicationFactorException) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, c.getMessage());
            }
            if (c instanceof org.apache.kafka.common.errors.TimeoutException) {
                throw new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT, "Kafka no respondió a tiempo");
            }
            throw new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Error de Kafka: " + c.getMessage());
        }
    }
}