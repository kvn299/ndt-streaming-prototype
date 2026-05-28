package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.common.enums.IcmpType;
import com.github.kvn299.model.events.input.monitoring.IcmpStatsEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class IcmpStats implements Serializable {
    private IcmpType type;

    // Sampled: All fields arrive in a single, complete gNMI update notification -> need only one timestamp
    private Timestamped<IcmpMetrics> icmpMetrics;

    public void setInitialImmutableValues(IcmpStatsEvent event) {
        if (type != null) {
            throw new IllegalStateException("Fixed values already set. This method may not be called again.");
        }
        type = event.getType();
    }

    public void apply(IcmpStatsEvent event) {
        if (icmpMetrics == null) {
            IcmpMetrics initialMetrics = new IcmpMetrics();
            initialMetrics.apply(event);
            icmpMetrics = new Timestamped<>(initialMetrics, event.getTimestamp());
            return;
        }

        if (!icmpMetrics.isOlderThan(event.getTimestamp())) {
            return;
        }

        IcmpMetrics currentMetrics = icmpMetrics.getValue();
        currentMetrics.apply(event);
        icmpMetrics.setTimestampNs(event.getTimestamp());
    }
}
