package com.example.admin_service.consumer;

import com.example.admin_service.service.PuenteServiceBusService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PuenteKafkaServiceBusConsumer {

    private final PuenteServiceBusService puente;

    public PuenteKafkaServiceBusConsumer(PuenteServiceBusService puente) {
        this.puente = puente;
    }

    @KafkaListener(
            topics = "${app.kafka.topicos.estados}",
            groupId = "admin-puente-azure-group",
            containerFactory = "stringKafkaListenerContainerFactory",
            autoStartup = "${app.azure.puente.habilitado:true}")
    public void reenviar(ConsumerRecord<String, String> record) {
        if (record.value() == null || record.value().isBlank()) {
            throw new IllegalArgumentException("Mensaje vacío, no se reenvía a Azure");
        }
        puente.reenviar(record.topic(), record.partition(), record.offset(), record.key(), record.value());
    }
}
