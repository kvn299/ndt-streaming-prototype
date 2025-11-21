package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.telemetry.PlatformCpuEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class CpuMetrics implements Serializable {
    private String cpuIndex; // "all", "0", "1",...

    // These telemetry values are nullable because gNMI samples may omit individual values when the device cannot provide them.
    // Missing data is represented as null so no older values are carried under a newer timestamp (null = no value reported).
    // Example: average-per-minute is absent until the first minute elapsed, so null is stored until a value is reported.
    private Integer instant; // Percentage: 0-100
    private Integer averagePerMinute; // Percentage: 0-100

    public void setInitialImmutableValues(PlatformCpuEvent event) {
        if (cpuIndex != null) {
            throw new IllegalStateException("Fixed values already set. This method may not be called again.");
        }
        cpuIndex = event.getCpuIndex();
    }

    public void apply(PlatformCpuEvent event) {
        instant = event.getInstant();
        averagePerMinute = event.getAveragePerMinute();
    }
}
