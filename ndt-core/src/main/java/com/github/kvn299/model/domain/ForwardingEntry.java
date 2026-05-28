package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.events.input.config.AftIpv4EntryEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class ForwardingEntry implements Serializable {
    // networkInstanceName omitted because it's always "default" in this project (same goes for nextHopGroupNetworkInstance)
    private String ipv4EntryPrefix;

    private Timestamped<Long> nextHopGroup;
    private Timestamped<String> originProtocol;

    public void setInitialImmutableValues(AftIpv4EntryEvent event) {
        if (ipv4EntryPrefix != null) {
            throw new IllegalStateException("Fixed values already set. This method may not be called again.");
        }
        ipv4EntryPrefix = event.getIpv4EntryPrefix();
    }

    public void apply(AftIpv4EntryEvent event) {
        long newTs = event.getTimestamp();
        nextHopGroup = Timestamped.updateOrCreate(nextHopGroup, event.getNextHopGroup(), newTs);
        originProtocol = Timestamped.updateOrCreate(originProtocol, event.getOriginProtocol(), newTs);
    }
}
