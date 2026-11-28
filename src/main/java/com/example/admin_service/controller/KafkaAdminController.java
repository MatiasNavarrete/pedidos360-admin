package com.example.admin_service.controller;

import com.example.admin_service.service.AuditoriaService;
import com.example.admin_service.service.KafkaAdminService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.Set;

@RestController
@RequestMapping("/api/kafka")
public class KafkaAdminController {

    public record CrearTopicoRequest(
            @NotBlank(message = "El nombre del tópico es obligatorio") String nombre,
            @Min(value = 1, message = "particiones debe ser >= 1") int particiones,
            @Min(value = 1, message = "replicas debe ser >= 1") int replicas,
            Map<String, String> configuraciones) {}

    private final KafkaAdminService kafkaAdminService;
    private final AuditoriaService auditoriaService;

    public KafkaAdminController(KafkaAdminService kafkaAdminService, AuditoriaService auditoriaService) {
        this.kafkaAdminService = kafkaAdminService;
        this.auditoriaService = auditoriaService;
    }

    // ---------- Tópicos ----------

    @GetMapping("/topicos")
    public Set<String> listarTopicos() {
        return kafkaAdminService.listarTopicos();
    }

    @GetMapping("/topicos/{nombre}")
    public Map<String, Object> describirTopico(@PathVariable String nombre) {
        return kafkaAdminService.describirTopico(nombre);
    }

    @PostMapping("/topicos")
    @ResponseStatus(HttpStatus.CREATED)
    public Map<String, String> crearTopico(@Valid @RequestBody CrearTopicoRequest req) {
        kafkaAdminService.crearTopicoConConfiguracion(
                req.nombre(), req.particiones(), (short) req.replicas(), req.configuraciones());
        return Map.of("mensaje", "Tópico creado: " + req.nombre());
    }

    @PutMapping("/topicos/{nombre}/config")
    public Map<String, String> actualizarConfiguracion(@PathVariable String nombre,
                                                       @RequestBody Map<String, String> configuraciones) {
        kafkaAdminService.actualizarConfiguracion(nombre, configuraciones);
        return Map.of("mensaje", "Configuración actualizada en: " + nombre);
    }

    @PutMapping("/topicos/{nombre}/particiones")
    public Map<String, String> aumentarParticiones(@PathVariable String nombre, @RequestParam int total) {
        kafkaAdminService.aumentarParticiones(nombre, total);
        return Map.of("mensaje", "Particiones actualizadas en: " + nombre);
    }

    @DeleteMapping("/topicos/{nombre}")
    public Map<String, String> eliminarTopico(@PathVariable String nombre) {
        kafkaAdminService.eliminarTopico(nombre);
        return Map.of("mensaje", "Tópico eliminado: " + nombre);
    }

    // ---------- Consumer groups ----------

    @GetMapping("/grupos")
    public List<String> listarGrupos() {
        return kafkaAdminService.listarGrupos();
    }

    @GetMapping("/grupos/{groupId}")
    public Map<String, Object> describirGrupo(@PathVariable String groupId) {
        return kafkaAdminService.describirGrupo(groupId);
    }

    @DeleteMapping("/grupos/{groupId}")
    public Map<String, String> eliminarGrupo(@PathVariable String groupId) {
        kafkaAdminService.eliminarGrupo(groupId);
        return Map.of("mensaje", "Grupo eliminado: " + groupId);
    }

    // ---------- Auditoría (últimos eventos consumidos) ----------

    @GetMapping("/auditoria")
    public List<AuditoriaService.EventoAuditado> auditoria() {
        return auditoriaService.ultimos();
    }
}