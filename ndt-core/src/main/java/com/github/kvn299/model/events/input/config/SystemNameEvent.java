package com.github.kvn299.model.events.input.config;

import com.github.kvn299.model.events.input.GnmiEvent;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Map;

@Getter
@Setter
@NoArgsConstructor
public class SystemNameEvent extends GnmiEvent {
    // Tags, should never be null (has no specific Tags)

    // Values, may be null
    private String hostName; // string

    private String domainName; // typedef/string ("domain-name")

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        if (values == null) {
            return;
        }
        this.hostName = (String) values.get("host-name");
        this.domainName = (String) values.get("domain-name");
    }
}
