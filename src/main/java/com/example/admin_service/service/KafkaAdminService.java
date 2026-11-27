package com.example.admin_service.service;

import com.example.admin_service.dto.AdminEventoDto;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;

@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);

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

    public Set<String> listarTopicos() throws ExecutionException, InterruptedException {
        try (AdminClient adminClient = crearAdminClient()) {
            return adminClient.listTopics().names().get();
        }
    }

    public void crearTopico(String nombre, int particiones, short replicacion, String retentionMs)
            throws ExecutionException, InterruptedException {
        try (AdminClient adminClient = crearAdminClient()) {
            NewTopic topic = new NewTopic(nombre, particiones, replicacion);
            if (retentionMs != null && !retentionMs.isBlank()) {
                topic.configs(Map.of(org.apache.kafka.common.config.TopicConfig.RETENTION_MS_CONFIG, retentionMs));
            }
            adminClient.createTopics(Collections.singletonList(topic)).all().get();
            publicarEventoAdmin("TOPICO_CREADO", nombre, Map.of("particiones", particiones, "replicacion", replicacion));
        }
    }

    public void eliminarTopico(String nombre) throws ExecutionException, InterruptedException {
        try (AdminClient adminClient = crearAdminClient()) {
            adminClient.deleteTopics(List.of(nombre)).all().get();
            publicarEventoAdmin("TOPICO_ELIMINADO", nombre, Map.of("topico", nombre));
        }
    }

    private AdminClient crearAdminClient() {
        return AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
    }
}