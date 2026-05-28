package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.monitoring.PlatformCpuEvent;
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

    // gNMI subscription uses parent path with json_ietf encoding, so all fields arrive atomically in a single event
    // with the same timestamp -> no null-checks needed during apply()
    private Integer instant; // Percentage: 0-100
    private Integer averagePerMinute; // Percentage: 0-100 (1 minute average)
    private Integer average5Minutes; // Percentage: 0-100 (5 minute average)
    private Integer average15Minutes; // Percentage: 0-100 (15 minute average)

    public void setInitialImmutableValues(PlatformCpuEvent event) {
        if (cpuIndex != null) {
            throw new IllegalStateException("Fixed values already set. This method may not be called again.");
        }
        cpuIndex = event.getCpuIndex();
    }

    public void apply(PlatformCpuEvent event) {
        instant = event.getInstant();
        averagePerMinute = event.getAveragePerMinute();
        average5Minutes = event.getAverage5Minutes();
        average15Minutes = event.getAverage15Minutes();
    }
}
