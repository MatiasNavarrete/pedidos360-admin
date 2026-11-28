package com.example.admin_service.consumer;

import com.example.admin_service.service.PuenteServiceBusService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PuenteKafkaServiceBusConsumer {

    private static final Logger log = LoggerFactory.getLogger(PuenteKafkaServiceBusConsumer.class);

    private final PuenteServiceBusService puente;

    public PuenteKafkaServiceBusConsumer(PuenteServiceBusService puente) {
        this.puente = puente;
    }

    @KafkaListener(
            topics = {"${app.kafka.topicos.estados}", "${app.kafka.topicos.pedidos}"},
            groupId = "admin-puente-azure-group",
            containerFactory = "stringKafkaListenerContainerFactory",
            autoStartup = "${app.azure.puente.habilitado:true}")
    public void reenviar(ConsumerRecord<String, String> record) {
        log.info("Mensaje recibido en puente [topico={}, particion={}, offset={}, clave={}]",
                record.topic(), record.partition(), record.offset(), record.key());
        puente.reenviar(record.topic(), record.partition(), record.offset(), record.key(), record.value());
    }
}