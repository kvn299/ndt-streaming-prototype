package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.common.enums.AdminState;
import com.github.kvn299.model.common.enums.PortSpeed;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.InterfaceEvent;
import com.github.kvn299.model.events.input.SubinterfaceEvent;
import com.github.kvn299.model.events.input.config.InterfaceAdminStateEvent;
import com.github.kvn299.model.events.input.config.InterfaceIfIndexEvent;
import com.github.kvn299.model.events.input.config.InterfacePortSpeedEvent;
import com.github.kvn299.model.events.input.monitoring.InterfaceTrafficRateEvent;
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
public class InterfaceReport implements Serializable {
    private String interfaceName;

    private Timestamped<AdminState> adminState;
    // ifIndex is stable (rarely changes), timestamp probably not needed but kept for consistency
    private Timestamped<Long> ifIndex;
    // Port speed should rarely change, but is possible, e.g. due to admin reconfiguration or hardware changes -> use timestamp
    private Timestamped<PortSpeed> portSpeed;

    // Interface-level monitoring metrics (traffic rates, etc.)
    private InterfaceMetrics metrics;

    // Map: subinterface index -> SubinterfaceReport
    private Map<Integer, SubinterfaceReport> subinterfaces = new HashMap<>();

    public void setInitialImmutableValues(InterfaceEvent event) {
        if (interfaceName != null) {
            throw new IllegalStateException("Fixed values already set. This method may not be called again.");
        }
        interfaceName = event.getInterfaceName();
    }

    public void apply(GnmiEvent gnmiEvent) {
        if (gnmiEvent instanceof InterfaceAdminStateEvent event) {
            insertInterfaceAdminStateEvent(event);
        } else if (gnmiEvent instanceof InterfaceIfIndexEvent event) {
            insertInterfaceIfIndexEvent(event);
        } else if (gnmiEvent instanceof InterfacePortSpeedEvent event) {
            insertInterfacePortSpeedEvent(event);
        } else if (gnmiEvent instanceof InterfaceTrafficRateEvent event) {
            insertInterfaceTrafficRateEvent(event);
        } else if (gnmiEvent instanceof SubinterfaceEvent event) {
            insertSubinterfaceEvent(event);
        } else {
            throw new IllegalArgumentException("Unsupported interface event type: " + gnmiEvent.getClass());
        }
    }

    private void insertInterfaceAdminStateEvent(InterfaceAdminStateEvent event) {
        if (event.getAdminState() != null) {
            adminState = Timestamped.updateOrCreate(adminState, event.getAdminState(), event.getTimestamp());
        }
    }

    private void insertInterfaceIfIndexEvent(InterfaceIfIndexEvent event) {
        if (event.getIfIndex() != null) {
            ifIndex = Timestamped.updateOrCreate(ifIndex, event.getIfIndex(), event.getTimestamp());
        }
    }

    private void insertInterfacePortSpeedEvent(InterfacePortSpeedEvent event) {
        if (event.getPortSpeed() != null) {
            portSpeed = Timestamped.updateOrCreate(portSpeed, event.getPortSpeed(), event.getTimestamp());
        }
    }

    private void insertInterfaceTrafficRateEvent(InterfaceTrafficRateEvent event) {
        if (metrics == null) {
            metrics = new InterfaceMetrics();
        }
        metrics.apply(event);
    }

    private void insertSubinterfaceEvent(SubinterfaceEvent event) {
        int subinterfaceIndex = event.getSubinterfaceIndex();
        SubinterfaceReport subinterfaceReport = subinterfaces.get(subinterfaceIndex);
        if (subinterfaceReport == null) {
            subinterfaceReport = new SubinterfaceReport();
            subinterfaceReport.setInitialImmutableValues(event);
            subinterfaces.put(subinterfaceIndex, subinterfaceReport);
        }
        subinterfaceReport.apply(event);
    }
}
