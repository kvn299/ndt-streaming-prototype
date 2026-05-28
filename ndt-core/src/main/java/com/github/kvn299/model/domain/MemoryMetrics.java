package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.monitoring.PlatformMemoryEvent;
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
    // gNMI subscription uses parent path with json_ietf encoding, so all fields arrive atomically in a single event
    // with the same timestamp -> no null-checks needed during apply()
    private Long utilizationPercent; // Percentage: 0-100
    private Long freeBytes;
    private Long physicalBytes; // Total physical memory

    public void apply(PlatformMemoryEvent event) {
        utilizationPercent = event.getUtilization();
        freeBytes = event.getFree();
        physicalBytes = event.getPhysical();
    }
}
