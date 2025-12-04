package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.common.enums.OperState;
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
    private int subinterfaceIndex; // uint32 (should be Long to cover full range, but int is enough in practice)
    private Timestamped<OperState> operState;

    public void setInitialImmutableValues(SubinterfaceOperStateEvent event) {
        if (interfaceName != null) {
            throw new IllegalStateException("Fixed values already set. This method may not be called again.");
        }
        interfaceName = event.getInterfaceName();
        subinterfaceIndex = event.getSubinterfaceIndex();
    }

    public void apply(SubinterfaceOperStateEvent event) {
        operState = Timestamped.updateOrCreate(operState, event.getOperState(), event.getTimestamp());
    }
}
