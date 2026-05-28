package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.monitoring.SubinterfaceStatsEvent;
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
    // gNMI subscription uses parent path with json_ietf encoding, so all fields arrive atomically in a single event
    // with the same timestamp -> no null-checks needed during apply()
    private Long inOctets;
    private Long outOctets;
    private Long inPackets;
    private Long outPackets;
    private Long inDiscardedPackets;
    private Long outDiscardedPackets;
    private Long inErrorPackets;
    private Long outErrorPackets;
    private Long inForwardedPackets;
    private Long outForwardedPackets;
    private Long inForwardedOctets;
    private Long outForwardedOctets;

    public void apply(SubinterfaceStatsEvent event) {
        inOctets = event.getInOctets();
        outOctets = event.getOutOctets();
        inPackets = event.getInPackets();
        outPackets = event.getOutPackets();
        inDiscardedPackets = event.getInDiscardedPackets();
        outDiscardedPackets = event.getOutDiscardedPackets();
        inErrorPackets = event.getInErrorPackets();
        outErrorPackets = event.getOutErrorPackets();
        inForwardedPackets = event.getInForwardedPackets();
        outForwardedPackets = event.getOutForwardedPackets();
        inForwardedOctets = event.getInForwardedOctets();
        outForwardedOctets = event.getOutForwardedOctets();
    }
}
