package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.events.input.monitoring.InterfaceTrafficRateEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class InterfaceMetrics implements Serializable {
    // Sampled: All fields arrive in a single, complete gNMI update notification -> need only one timestamp
    private Timestamped<TrafficRate> trafficRate;

    // Future extension: From /interface/statistics (if needed)
    // private Timestamped<InterfaceStatistics> statistics;

    public void apply(InterfaceTrafficRateEvent event) {
        TrafficRate rate = new TrafficRate(event.getInBps(), event.getOutBps());
        trafficRate = Timestamped.updateOrCreate(trafficRate, rate, event.getTimestamp());
    }
}
