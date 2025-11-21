package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.telemetry.SubinterfaceStatsEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class SubinterfaceMetrics implements Serializable {
    // These counters are nullable because gNMI samples may omit individual values when the device cannot provide them.
    // Missing data is represented as null so no older values are carried under a newer timestamp (null = no value reported).
    private Long inOctets;
    private Long outOctets;
    private Long inPackets;
    private Long outPackets;
    private Long inDiscardedPackets;
    private Long outDiscardedPackets;
    private Long inErrorPackets;
    private Long outErrorPackets;

    public void apply(SubinterfaceStatsEvent event) {
        inOctets = event.getInOctets();
        outOctets = event.getOutOctets();
        inPackets = event.getInPackets();
        outPackets = event.getOutPackets();
        inDiscardedPackets = event.getInDiscardedPackets();
        outDiscardedPackets = event.getOutDiscardedPackets();
        inErrorPackets = event.getInErrorPackets();
        outErrorPackets = event.getOutErrorPackets();
    }
}
