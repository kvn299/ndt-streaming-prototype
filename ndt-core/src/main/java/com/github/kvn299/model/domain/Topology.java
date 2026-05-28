package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.GnmiEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class Topology implements Serializable {
    // Don't use too dynamic data so the broadcast doesn't happen too frequently, focus on actual topology data and
    // not things like throughput. This should be part of the monitoring stream.

    // Map: nodeId -> RouterInfo
    private Map<String, RouterInfo> routerInfoMap = new HashMap<>();

    public void apply(GnmiEvent event) {
        String nodeId = event.getNodeId();
        RouterInfo routerInfo = routerInfoMap.get(nodeId);

        if (routerInfo == null) {
            routerInfo = new RouterInfo();
            routerInfo.setInitialImmutableValues(event);
            routerInfoMap.put(nodeId, routerInfo);
        }
        routerInfo.apply(event);
    }
}
