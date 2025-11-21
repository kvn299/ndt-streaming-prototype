package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.common.enums.AdminState;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.InterfaceEvent;
import com.github.kvn299.model.events.input.SubinterfaceEvent;
import com.github.kvn299.model.events.input.state.InterfaceAdminStateEvent;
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
            insertInterfaceEvent(event);
        } else if (gnmiEvent instanceof SubinterfaceEvent event) {
            insertSubinterfaceEvent(event);
        } else {
            throw new IllegalArgumentException("Unsupported interface event type: " + gnmiEvent.getClass());
        }
    }

    private void insertInterfaceEvent(InterfaceAdminStateEvent event) {
        if (event.getAdminState() != null) {
            adminState = Timestamped.updateOrCreate(adminState, event.getAdminState(), event.getTimestamp());
        }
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
