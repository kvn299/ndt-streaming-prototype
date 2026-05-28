package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.PlatformEvent;
import com.github.kvn299.model.events.input.monitoring.PlatformCpuEvent;
import com.github.kvn299.model.events.input.monitoring.PlatformMemoryEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class PlatformMetrics implements Serializable {
    private String controlSlot;

    // CPU metrics (per cpu index)
    // cpuIndex ("all", "0", "1",...) -> Timestamped<CpuMetrics>
    private Map<String, Timestamped<CpuMetrics>> cpuMetricsMap = new HashMap<>();

    // Memory metrics
    // Sampled: All fields arrive in a single, complete gNMI update notification -> need only one timestamp
    private Timestamped<MemoryMetrics> memoryMetrics;

    public void setInitialImmutableValues(PlatformEvent event) {
        if (controlSlot != null) {
            throw new IllegalStateException("Fixed values already set. This method may not be called again.");
        }
        controlSlot = event.getControlSlot();
    }

    public void apply(GnmiEvent gnmiEvent) {
        if (gnmiEvent instanceof PlatformCpuEvent event) {
            insertPlatformCpuEvent(event);
        } else if (gnmiEvent instanceof PlatformMemoryEvent event) {
            insertPlatformMemoryEvent(event);
        } else {
            throw new IllegalArgumentException("Unsupported platform event type: " + gnmiEvent.getClass());
        }
    }

    private void insertPlatformCpuEvent(PlatformCpuEvent event) {
        String cpuIndex = event.getCpuIndex();
        Timestamped<CpuMetrics> timestampedCpuMetrics = cpuMetricsMap.get(cpuIndex);

        if (timestampedCpuMetrics == null) {
            CpuMetrics initialMetrics = new CpuMetrics();
            initialMetrics.setInitialImmutableValues(event);
            initialMetrics.apply(event);
            cpuMetricsMap.put(cpuIndex, new Timestamped<>(initialMetrics, event.getTimestamp()));
            return;
        }

        if (!timestampedCpuMetrics.isOlderThan(event.getTimestamp())) {
            return;
        }

        CpuMetrics metrics = timestampedCpuMetrics.getValue();
        metrics.apply(event);
        timestampedCpuMetrics.setTimestampNs(event.getTimestamp());
    }

    private void insertPlatformMemoryEvent(PlatformMemoryEvent event) {
        if (memoryMetrics == null) {
            MemoryMetrics initialMetrics = new MemoryMetrics();
            initialMetrics.apply(event);
            memoryMetrics = new Timestamped<>(initialMetrics, event.getTimestamp());
            return;
        }

        if (!memoryMetrics.isOlderThan(event.getTimestamp())) {
            return;
        }

        MemoryMetrics updatedMetrics = memoryMetrics.getValue();
        updatedMetrics.apply(event);
        memoryMetrics.setTimestampNs(event.getTimestamp());
    }
}
