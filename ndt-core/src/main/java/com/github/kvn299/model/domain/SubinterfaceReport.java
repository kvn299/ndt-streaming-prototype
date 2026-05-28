package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.common.enums.AdminState;
import com.github.kvn299.model.events.input.SubinterfaceEvent;
import com.github.kvn299.model.events.input.config.InterfaceIpv4AddressEvent;
import com.github.kvn299.model.events.input.config.SubinterfaceAdminStateEvent;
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
public class SubinterfaceReport implements Serializable {
    private String interfaceName;
    private int subinterfaceIndex; // uint32 (should be Long to cover full range, but int is enough in practice)

    // Config data
    private Timestamped<AdminState> adminState;
    private Timestamped<String> ipv4AddressCidr;

    // Monitoring data
    // Sampled: All fields arrive in a single, complete gNMI update notification -> need only one timestamp
    private Timestamped<SubinterfaceMetrics> subinterfaceMetrics;

    public void setInitialImmutableValues(SubinterfaceEvent event) {
        if (interfaceName != null) {
            throw new IllegalStateException("Fixed values already set. This method may not be called again.");
        }
        interfaceName = event.getInterfaceName();
        subinterfaceIndex = event.getSubinterfaceIndex();
    }

    public void apply(SubinterfaceEvent subinterfaceEvent) {
        if (subinterfaceEvent instanceof SubinterfaceAdminStateEvent event) {
            insertAdminStateEvent(event);
        } else if (subinterfaceEvent instanceof InterfaceIpv4AddressEvent event) {
            insertIpv4AddressEvent(event);
        } else if (subinterfaceEvent instanceof SubinterfaceStatsEvent event) {
            insertSubinterfaceStatsEvent(event);
        } else {
            throw new IllegalArgumentException("Unsupported subinterface event type: " + subinterfaceEvent.getClass());
        }
    }

    private void insertAdminStateEvent(SubinterfaceAdminStateEvent event) {
        if (event.getAdminState() != null) {
            adminState = Timestamped.updateOrCreate(adminState, event.getAdminState(), event.getTimestamp());
        }
    }

    private void insertIpv4AddressEvent(InterfaceIpv4AddressEvent event) {
        // IPv4 address is in the tags (addressIpPrefix), not in values -> can't be null
        ipv4AddressCidr = Timestamped.updateOrCreate(ipv4AddressCidr, event.getAddressIpPrefix(), event.getTimestamp());
    }

    private void insertSubinterfaceStatsEvent(SubinterfaceStatsEvent event) {
        if (subinterfaceMetrics == null) {
            SubinterfaceMetrics initialMetrics = new SubinterfaceMetrics();
            initialMetrics.apply(event);
            subinterfaceMetrics = new Timestamped<>(initialMetrics, event.getTimestamp());
            return;
        }

        if (!subinterfaceMetrics.isOlderThan(event.getTimestamp())) {
            return;
        }

        SubinterfaceMetrics currentMetrics = subinterfaceMetrics.getValue();
        currentMetrics.apply(event);
        subinterfaceMetrics.setTimestampNs(event.getTimestamp());
    }
}
