package com.example.admin_service.config;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.Map;

@Configuration
public class KafkaTopicosConfig {

    private static final String DIA_1 = String.valueOf(24L * 60 * 60 * 1000);
    private static final String DIAS_3 = String.valueOf(3L * 24 * 60 * 60 * 1000);
    private static final String DIAS_7 = String.valueOf(7L * 24 * 60 * 60 * 1000);
    private static final String DIAS_30 = String.valueOf(30L * 24 * 60 * 60 * 1000);

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${app.kafka.replicas:2}")
    private int replicas;

    @Bean
    public KafkaAdmin kafkaAdmin() {
        KafkaAdmin admin = new KafkaAdmin(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
        admin.setFatalIfBrokerNotAvailable(false);
        return admin;
    }

    // Eventos de pedidos: mayor volumen -> 3 particiones, se borran a los 7 días
    @Bean
    public NewTopic pedidosEventosTopic(@Value("${app.kafka.topicos.pedidos}") String nombre) {
        return TopicBuilder.name(nombre).partitions(3).replicas(replicas)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.RETENTION_MS_CONFIG, DIAS_7)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1")
                .build();
    }

    // Estado actual de cada pedido (clave = id): interesa el último valor -> compact
    @Bean
    public NewTopic pedidosEstadosTopic(@Value("${app.kafka.topicos.estados}") String nombre) {
        return TopicBuilder.name(nombre).partitions(3).replicas(replicas)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
                .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.1")
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1")
                .build();
    }

    // Catálogo: volumen medio, retención corta
    @Bean
    public NewTopic catalogoEventosTopic(@Value("${app.kafka.topicos.catalogo}") String nombre) {
        return TopicBuilder.name(nombre).partitions(2).replicas(replicas)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.RETENTION_MS_CONFIG, DIAS_3)
                .build();
    }

    // Auditoría de admin: bajo volumen y orden estricto -> 1 partición
    @Bean
    public NewTopic adminEventosTopic(@Value("${app.kafka.topicos.admin-eventos}") String nombre) {
        return TopicBuilder.name(nombre).partitions(1).replicas(replicas)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.RETENTION_MS_CONFIG, DIA_1)
                .build();
    }

    // Mensajes fallidos (DLT): retención larga para poder revisarlos
    @Bean
    public NewTopic dltTopic(@Value("${app.kafka.topicos.dlt}") String nombre) {
        return TopicBuilder.name(nombre).partitions(1).replicas(replicas)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.RETENTION_MS_CONFIG, DIAS_30)
                .build();
    }
}