package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.events.input.topology.OperState;
import com.github.kvn299.model.events.input.topology.SubinterfaceOperStateEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class SubinterfaceInfo implements Serializable {
    private String interfaceName;
    private int subinterfaceIndex;
    private Timestamped<OperState> operState;

    public void setInitialImmutableValues(SubinterfaceOperStateEvent event) {
        if (interfaceName != null) {
            throw new IllegalStateException("Fixed values already set. This method may not be called again.");
        }
        interfaceName = event.getInterfaceName();
        subinterfaceIndex = event.getSubinterfaceIndex();
    }

    public void apply(SubinterfaceOperStateEvent event) {
        OperState newOperState = event.getOperState();
        if (newOperState == null) {
            return;
        }
        if (operState == null) {
            operState = new Timestamped<>(newOperState, event.getTimestamp());
        } else {
            operState.updateIfOutdated(newOperState, event.getTimestamp());
        }
    }
}
