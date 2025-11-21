package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.telemetry.IcmpStatsEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class IcmpMetrics implements Serializable {
    // These counters are nullable because gNMI samples may omit individual values when the device cannot provide them.
    // Missing data is represented as null so no older values are carried under a newer timestamp (null = no value reported).
    private Long inPackets;
    private Long outPackets;
    private Long outErrorPackets;

    public void apply(IcmpStatsEvent event) {
        inPackets = event.getInPackets();
        outPackets = event.getOutPackets();
        outErrorPackets = event.getOutErrorPackets();
    }
}
