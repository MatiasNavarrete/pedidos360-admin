package com.example.admin_service.dto;

import java.time.Instant;

public record AdminEventoDto(
        String evento,
        String recurso,
        Object detalle,
        Instant timestamp
) {}