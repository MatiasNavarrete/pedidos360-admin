package com.example.admin_service.consumer;

import com.example.admin_service.dto.AdminEventoDto;
import com.example.admin_service.service.AuditoriaService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class AdminEventoConsumer {

    private static final Logger log = LoggerFactory.getLogger(AdminEventoConsumer.class);

    private final AuditoriaService auditoriaService;

    public AdminEventoConsumer(AuditoriaService auditoriaService) {
        this.auditoriaService = auditoriaService;
    }

    @KafkaListener(topics = "${app.kafka.topicos.admin-eventos}", groupId = "admin-auditoria-group")
    public void consumir(ConsumerRecord<String, AdminEventoDto> record) {
        AdminEventoDto evento = record.value();
        if (evento == null || evento.evento() == null || evento.evento().isBlank()) {
            throw new IllegalArgumentException("Evento de administración inválido en " + record.topic());
        }
        log.info("Evento admin recibido [particion={}, offset={}, evento={}, recurso={}]",
                record.partition(), record.offset(), evento.evento(), evento.recurso());
        auditoriaService.registrar(record.topic(), record.partition(), record.offset(), record.key(), evento);
    }
}