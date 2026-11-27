package com.example.admin_service.controller;

import com.example.admin_service.dto.QueueRequestDto;
import com.example.admin_service.service.KafkaAdminService;
import com.example.admin_service.service.ServiceBusAdminService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Set;

@RestController
@RequestMapping("/queues")
public class AdminController {

    private final ServiceBusAdminService adminService;
    private final KafkaAdminService kafkaAdminService;

    public AdminController(ServiceBusAdminService adminService, KafkaAdminService kafkaAdminService) {
        this.adminService = adminService;
        this.kafkaAdminService = kafkaAdminService;
    }

    @PostMapping
    public ResponseEntity<String> createQueue(@Valid @RequestBody QueueRequestDto request) {
        adminService.createQueue(request.getName());
        kafkaAdminService.publicarEventoAdmin("COLA_CREADA", request.getName(), "Azure Service Bus");
        return ResponseEntity.status(HttpStatus.CREATED)
                .body("Cola '" + request.getName() + "' creada exitosamente en Azure Service Bus. ");
    }

    @DeleteMapping("/{name}")
    public ResponseEntity<String> deleteQueue(@PathVariable String name) {
        adminService.deleteQueue(name);
        kafkaAdminService.publicarEventoAdmin("COLA_ELIMINADA", name, "Azure Service Bus");
        return ResponseEntity.ok("Cola '" + name + "' eliminada exitosamente de Azure Service Bus.");
    }

    @GetMapping("/kafka/topics")
    public ResponseEntity<Set<String>> listarTopicosKafka() throws Exception {
        return ResponseEntity.ok(kafkaAdminService.listarTopicos());
    }
}