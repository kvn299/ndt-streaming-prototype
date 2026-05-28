package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.events.input.config.RouteTableNextHopGroupEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.util.HashSet;
import java.util.Set;

@Slf4j
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class NextHopGroup implements Serializable {
    // networkInstanceName omitted because it's always "default" in this project
    private long nextHopGroupIndex;

    private Timestamped<Boolean> backupActive;
    private Timestamped<Long> backupNextHopGroup;

    // List of next-hop IDs (system-wide unique identifiers)
    // The entire list represents a snapshot and needs notificationId tracking
    private Set<Long> nextHopIds = new HashSet<>(); // TODO: timestamped?

    // Track the last notification that updated the next-hop list
    // This is needed because gNMI sends the complete member list in each notification,
    // and we need to avoid processing scattered updates as incremental changes
    // private UUID lastNotificationId;

    public void setInitialImmutableValues(RouteTableNextHopGroupEvent event) {
        nextHopGroupIndex = event.getNextHopGroupIndex();
    }

    /**
     * Apply a RouteTableNextHopGroupEvent to update this next-hop group.
     * The next-hop list is treated as a snapshot: all members from the same notification
     * are collected and the list is replaced only when a new notification arrives.
     * This handles the fact that gNMI doesn't send explicit deletes for individual members.
     */
    public void apply(RouteTableNextHopGroupEvent event) {
        // TODO: implement
        log.warn("RouteTableNextHopGroupEvent handling not implemented yet for nextHopGroupIndex={}). Event will be ignored.", event.getNextHopGroupIndex());
    }
}
