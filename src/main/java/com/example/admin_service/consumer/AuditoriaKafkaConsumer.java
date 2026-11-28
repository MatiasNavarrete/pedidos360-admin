package com.example.admin_service.consumer;

import com.example.admin_service.service.AuditoriaService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class AuditoriaKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(AuditoriaKafkaConsumer.class);

    private final AuditoriaService auditoriaService;

    public AuditoriaKafkaConsumer(AuditoriaService auditoriaService) {
        this.auditoriaService = auditoriaService;
    }

    @KafkaListener(
            topics = {"${app.kafka.topicos.pedidos}", "${app.kafka.topicos.estados}", "${app.kafka.topicos.catalogo}"},
            groupId = "admin-monitor-group",
            containerFactory = "stringKafkaListenerContainerFactory")
    public void auditar(ConsumerRecord<String, String> record) {
        if (record.value() == null || record.value().isBlank()) {
            throw new IllegalArgumentException("Mensaje vacío en " + record.topic());
        }
        log.info("Auditoría [topico={}, particion={}, offset={}, clave={}]",
                record.topic(), record.partition(), record.offset(), record.key());
        auditoriaService.registrar(record.topic(), record.partition(), record.offset(), record.key(), record.value());
    }
}
