package com.berat.addressservice.event;

import java.time.Instant;

public record UserCreatedEvent(
        Long userId,
        String fullName,
        String email,
        Instant occurredAt
) {}
