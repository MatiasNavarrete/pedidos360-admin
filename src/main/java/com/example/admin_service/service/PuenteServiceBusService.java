package com.example.admin_service.service;

import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class PuenteServiceBusService {

    private static final Logger log = LoggerFactory.getLogger(PuenteServiceBusService.class);

    private final ServiceBusSenderClient sender;

    public PuenteServiceBusService(
            @Value("${spring.cloud.azure.servicebus.connection-string}") String connectionString,
            @Value("${app.azure.puente.cola}") String cola) {
        this.sender = new ServiceBusClientBuilder()
                .connectionString(connectionString)
                .sender()
                .queueName(cola)
                .buildClient();
    }

    public void reenviar(String topico, int particion, long offset, String clave, String json) {
        ServiceBusMessage mensaje = new ServiceBusMessage(json);
        mensaje.setMessageId("kafka-" + topico + "-" + particion + "-" + offset);
        mensaje.setContentType("application/json");
        mensaje.setSubject("kafka:" + topico);
        mensaje.getApplicationProperties().put("kafkaTopic", topico);
        mensaje.getApplicationProperties().put("kafkaParticion", particion);
        mensaje.getApplicationProperties().put("kafkaOffset", offset);
        if (clave != null) {
            mensaje.getApplicationProperties().put("kafkaClave", clave);
        }
        sender.sendMessage(mensaje);
        log.info("Puente Kafka -> Azure Service Bus OK [topico={}, particion={}, offset={}]", topico, particion, offset);
    }

    @PreDestroy
    public void cerrar() {
        sender.close();
    }
}
