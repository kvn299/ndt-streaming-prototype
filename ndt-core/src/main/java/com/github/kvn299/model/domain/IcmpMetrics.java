package com.github.kvn299.model.domain;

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
public class IcmpMetrics implements Serializable {
    // gNMI subscription uses parent path with json_ietf encoding, so all fields arrive atomically in a single event
    // with the same timestamp -> no null-checks needed during apply()
    private Long inPackets;
    private Long outPackets;
    private Long outErrorPackets;

    public void apply(IcmpStatsEvent event) {
        inPackets = event.getInPackets();
        outPackets = event.getOutPackets();
        outErrorPackets = event.getOutErrorPackets();
    }
}
