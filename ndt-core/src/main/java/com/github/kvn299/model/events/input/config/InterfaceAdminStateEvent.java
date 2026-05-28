package com.github.kvn299.model.events.input.config;

import com.github.kvn299.model.common.enums.AdminState;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.InterfaceEvent;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Map;

@Getter
@Setter
@NoArgsConstructor
public class InterfaceAdminStateEvent extends GnmiEvent implements InterfaceEvent {
    // Tags, should never be null
    @NotNull
    private String interfaceName; // string

    // Values, may be null
    @Nullable
    private AdminState adminState; // typedef/enumeration ("admin-state"); is never null because as of right now the subscription is only on this leaf

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
        this.interfaceName = (String) tags.get("interface_name");
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        if (values == null) {
            return;
        }
        this.adminState = AdminState.fromValue((String) values.get("admin-state"));
    }
}
