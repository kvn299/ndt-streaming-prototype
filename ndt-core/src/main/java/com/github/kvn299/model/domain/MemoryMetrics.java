package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.telemetry.PlatformMemoryEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class MemoryMetrics implements Serializable {
    // These telemetry values are nullable because gNMI samples may omit individual values when the device cannot provide them.
    // Missing data is represented as null so no older values are carried under a newer timestamp (null = no value reported).
    private Long utilizationBytes;
    private Long freeBytes;

    public void apply(PlatformMemoryEvent event) {
        utilizationBytes = event.getUtilization();
        freeBytes = event.getFree();
    }
}
