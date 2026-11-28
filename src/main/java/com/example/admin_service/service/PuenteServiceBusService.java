package com.example.admin_service.service;

import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class PuenteServiceBusService {

    private static final Logger log = LoggerFactory.getLogger(PuenteServiceBusService.class);

    private final ServiceBusSenderClient sender;
    private final ObjectMapper objectMapper = new ObjectMapper();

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
        JsonNode nodo = validarPayload(topico, particion, offset, clave, json);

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
        if (nodo.hasNonNull("evento")) {
            mensaje.getApplicationProperties().put("kafkaEvento", nodo.get("evento").asText());
        }

        sender.sendMessage(mensaje);
        log.info("Puente Kafka -> Azure Service Bus OK [topico={}, particion={}, offset={}, clave={}]",
                topico, particion, offset, clave);
    }

    private JsonNode validarPayload(String topico, int particion, long offset, String clave, String json) {
        if (json == null || json.isBlank()) {
            log.warn("Payload vacío rechazado [topico={}, particion={}, offset={}, clave={}]",
                    topico, particion, offset, clave);
            throw new IllegalArgumentException("Mensaje vacío, no se reenvía a Azure");
        }

        final JsonNode nodo;
        try {
            nodo = objectMapper.readTree(json);
        } catch (Exception e) {
            log.warn("Payload JSON inválido [topico={}, particion={}, offset={}, clave={}, error={}]",
                    topico, particion, offset, clave, e.getMessage());
            throw new IllegalArgumentException("Payload no es un JSON válido: " + e.getMessage(), e);
        }

        if (nodo == null || !nodo.isObject()) {
            throw new IllegalArgumentException("Payload JSON debe ser un objeto");
        }

        String evento = nodo.path("evento").asText("").trim();
        if (evento.isEmpty()) {
            throw new IllegalArgumentException("Payload inválido: falta el campo 'evento'");
        }

        boolean tieneContexto = nodo.hasNonNull("pedidoId")
                || nodo.hasNonNull("estado")
                || nodo.hasNonNull("payload")
                || nodo.hasNonNull("recurso")
                || nodo.hasNonNull("productoId");

        if (!tieneContexto) {
            throw new IllegalArgumentException("Payload inválido: sin datos de negocio ni contexto");
        }

        return nodo;
    }

    @PreDestroy
    public void cerrar() {
        sender.close();
    }
}