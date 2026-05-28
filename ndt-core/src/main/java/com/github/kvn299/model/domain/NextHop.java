package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.common.enums.FibNexthopType;
import com.github.kvn299.model.events.input.config.RouteTableNextHopEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class NextHop implements Serializable {
    // networkInstanceName omitted because it's always "default" in this project
    private long nextHopIndex;

    // There is no documentation in which cases a new NextHop object will be created in SR Linux,
    // so the Timestamped are based on educated guesses. NextHopGroup is probably not necessary but just to be sure...
    private FibNexthopType nexthopType;
    private String egressSubinterface;
    private Timestamped<Long> nextHopGroup;
    private Timestamped<Boolean> resolved;
    private Timestamped<Boolean> resourceAllocationFailed;

    public void setInitialImmutableValues(RouteTableNextHopEvent event) {
        nextHopIndex = event.getNextHopIndex();
    }

    public void apply(RouteTableNextHopEvent event) {
        if (event.getType() != null) {
            nexthopType = event.getType();
        }
        if (event.getSubinterface() != null) {
            egressSubinterface = event.getSubinterface();
        }
        long newTs = event.getTimestamp();
        nextHopGroup = Timestamped.updateOrCreate(nextHopGroup, event.getNextHopGroup(), newTs);
        resolved = Timestamped.updateOrCreate(resolved, event.getResolved(), newTs);
        resourceAllocationFailed = Timestamped.updateOrCreate(resourceAllocationFailed, event.getResourceAllocationFailed(), newTs);
    }
}
