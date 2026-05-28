package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.config.SystemNameEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class SystemIdentity implements Serializable {
    // Timestamped omitted here because the fields will rarely change (if ever), so out of order won't be a concern

    private String hostName;
    private String domainName;

    public void apply(SystemNameEvent event) {
        if (event.getHostName() != null) {
            hostName = event.getHostName();
        }
        if (event.getDomainName() != null) {
            domainName = event.getDomainName();
        }
    }
}
