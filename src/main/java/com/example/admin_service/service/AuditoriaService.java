package com.example.admin_service.service;

import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;

@Service
public class AuditoriaService {

    private static final int MAXIMO = 100;

    public record EventoAuditado(String topico, int particion, long offset, String clave,
                                 String contenido, Instant recibidoEn) {}

    private final Deque<EventoAuditado> eventos = new ConcurrentLinkedDeque<>();

    public void registrar(String topico, int particion, long offset, String clave, Object contenido) {
        eventos.addFirst(new EventoAuditado(topico, particion, offset, clave,
                String.valueOf(contenido), Instant.now()));
        while (eventos.size() > MAXIMO) {
            eventos.pollLast();
        }
    }

    public List<EventoAuditado> ultimos() {
        return new ArrayList<>(eventos);
    }
}
