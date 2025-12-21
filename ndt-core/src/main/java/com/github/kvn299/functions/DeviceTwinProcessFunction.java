package com.github.kvn299.functions;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.domain.*;
import com.github.kvn299.model.events.UnifiedNdtEvent;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.InterfaceEvent;
import com.github.kvn299.model.events.input.PlatformEvent;
import com.github.kvn299.model.events.input.state.*;
import com.github.kvn299.model.events.input.telemetry.IcmpStatsEvent;
import com.github.kvn299.model.events.internal.MicroFlowEvent;
import com.github.kvn299.model.events.internal.VirtualHopEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Central processing unit for all events related to a specific network device.
 * <p>
 * Note on why the state is fine-grained like this:
 * Using multiple, specific state objects allows for fine-grained, efficient updates. When a single value changes, only
 * the corresponding state object needs to be read, modified and written back. If a single, large state was used, e.g. ValueState<DeviceFullState>,
 * the advantage would be encapsulation but at the cost of performance/efficiency/scalability: Any minor change would force Flink to read, deserialize,
 * update, re-serialize and write back the ENTIRE large state object. This is not only inefficient in itself but would also negatively impact checkpoint size.
 * <p>
 * The pattern used in TopologyProcessFunction of using a local variable to store the state until a snapshot is taken, is not possible here.
 * Since an instance variable is shared among all keys handled by a single subtask (same operator instance), it would mix the state of
 * multiple keys and break key isolation. Flink’s keyed state is automatically partitioned per key by the runtime, guaranteeing consistency and fault tolerance across checkpoints.
 * <p>
 * Manually keeping a Map<Key, State> inside the operator to emulate keyed state is also not a valid alternative:
 * Even if that map is manually checkpoint: During rescaling or recovery, Flink would have no way to redistribute the per-key data correctly across subtasks.
 * Flink's makes sure that keyed state is isolated per-key, scales with respect to the partitioning and is efficiently redistributed.
 */
@Slf4j
public class DeviceTwinProcessFunction extends KeyedBroadcastProcessFunction<String, UnifiedNdtEvent, Timestamped<Topology>, VirtualHopEvent> {
    // TODO: SIND WATERMARKS EIN PROBLEM WEGEN TIMESTAMPS BEI VHE?

    private static final String TOPOLOGY_KEY = "topology";

    private final MapStateDescriptor<String, Timestamped<Topology>> topologyStateDescriptor = new MapStateDescriptor<>(
            "topology-broadcast-state",
            Types.STRING,
            TypeInformation.of(new TypeHint<Timestamped<Topology>>() {
            })
    );

    // Route Table:
    // The route table cannot be held as a single POJO/class because its components (routes, next-hop-groups, next-hops) as independent,
    // asynchronous gNMI events. These updates have to be processed into separate MapStates to handle out-of-order arrival and
    // build a consistent view.
    // In principle, the networkInstanceName should also be considered and the map be built from ForwardingEntry objects per network instance.
    // However, since this project uses only the default network instance, that logic is omitted here.
    // 1. ipv4EntryPrefix -> ForwardingEntry
    private transient MapState<String, ForwardingEntry> prefixToForwardingEntry;
    // 2. nextHopGroupIndex -> NextHopGroup
    private transient MapState<Long, NextHopGroup> nextHopGroupIdToNextHopGroup;
    // 3. nextHopIndex -> NextHop
    private transient MapState<Long, NextHop> nextHopIdToNextHop;

    // Interface state (with nested Subinterfaces):
    // interfaceName -> InterfaceReport
    private transient MapState<String, InterfaceReport> interfaceNameToReport;

    // Lookup for sFlow ifIndex mapping:
    // sFlow packets reference interfaces by ifIndex (e.g., "out_if" field). While ifIndex is stored in InterfaceReport,
    // this separate MapState provides O(1) lookup without reading full InterfaceReports from State.
    // Note: ifIndex is stable (rarely changes), timestamp probably not needed but kept for consistency.
    private transient MapState<Long, Timestamped<String>> ifIndexToName;

    // System:
    private transient ValueState<SystemIdentity> systemIdentity;

    // Platform Telemetry (per control slot):
    // controlSlot -> PlatformMetrics
    private transient MapState<String, PlatformMetrics> controlSlotToPlatformMetrics;

    // ICMP Statistics (per ICMP type):
    // type -> IcmpStats
    private transient MapState<String, IcmpStats> icmpTypeToIcmpStats;

    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);
        initRouteTableStates();
        initInterfaceReportState();
        initIfIndexLookupState();
        initSystemIdentityState();
        initPlatformMetricsState();
        initIcmpStatsState();
    }


    @Override
    public void processBroadcastElement(
            Timestamped<Topology> topology,
            KeyedBroadcastProcessFunction<String, UnifiedNdtEvent, Timestamped<Topology>, VirtualHopEvent>.Context ctx,
            Collector<VirtualHopEvent> out
    ) throws Exception {
        // Store topology update in broadcast state
        // Using a single key map since there's only one global topology but broadcast state is map-based
        ctx.getBroadcastState(topologyStateDescriptor).put(TOPOLOGY_KEY, topology);
    }

    @Override
    public void processElement(
            UnifiedNdtEvent unifiedNdtEvent,
            KeyedBroadcastProcessFunction<String, UnifiedNdtEvent, Timestamped<Topology>, VirtualHopEvent>.ReadOnlyContext ctx,
            Collector<VirtualHopEvent> out
    ) throws Exception {
        Timestamped<Topology> topology = ctx.getBroadcastState(topologyStateDescriptor).get(TOPOLOGY_KEY);

        if (unifiedNdtEvent instanceof GnmiEvent gnmiEvent) {
            log.debug("Processing GnmiEvent: type={}, nodeId={}, timestamp={}", gnmiEvent.getName(),
                    gnmiEvent.getNodeId(), gnmiEvent.getTimestamp());
            processEvent(gnmiEvent);
        } else if (unifiedNdtEvent instanceof MicroFlowEvent microFlowEvent) {
            log.debug("Processing MicroFlowEvent: flowId={}, nodeId={}, bytes={}",
                    microFlowEvent.getFlowId(), microFlowEvent.getNodeId(), microFlowEvent.getEstimatedBytes());

            // TODO: Implement MicroFlowEvent processing
            // 1. Update FlowContext in state
            // 2. Perform FIB lookup (don't implement now, is part of validation)
            // 3. Generate VHE (only possible if topology and necessary fields exist, else don't generate VHE/drop)
            // 4. Start/reset validation timer (ABER: sollte vlt. als erstes und was wenn erst MicroFlow und dann VHE kommt? Dann darf ja kein Timer gestartet werden)
        }

        // TODO: Add handling for other event types
    }

    private void processEvent(GnmiEvent gnmiEvent) throws Exception {
        // Route table related events
        if (gnmiEvent instanceof AftIpv4EntryEvent
                || gnmiEvent instanceof RouteTableNextHopGroupEvent
                || gnmiEvent instanceof RouteTableNextHopEvent) {
            updateRouteTable(gnmiEvent);
        }
        // Interface/Subinterface related events
        else if (gnmiEvent instanceof InterfaceEvent) {
            updateInterfaceReport(gnmiEvent);
        }
        // System related events
        else if (gnmiEvent instanceof SystemNameEvent event) {
            updateSystemIdentity(event);
        }
        // Platform related events
        else if (gnmiEvent instanceof PlatformEvent) {
            updatePlatformMetrics(gnmiEvent);
        }
        // ICMP related events
        else if (gnmiEvent instanceof IcmpStatsEvent event) {
            updateIcmpStats(event);
        }
    }

    private void updateRouteTable(GnmiEvent gnmiEvent) throws Exception {
        if (gnmiEvent instanceof AftIpv4EntryEvent event) {
            String ipv4EntryPrefix = event.getIpv4EntryPrefix();
            ForwardingEntry forwardingEntry = prefixToForwardingEntry.get(ipv4EntryPrefix);
            if (forwardingEntry == null) {
                forwardingEntry = new ForwardingEntry();
                forwardingEntry.setInitialImmutableValues(event);
            }
            forwardingEntry.apply(event);
            prefixToForwardingEntry.put(ipv4EntryPrefix, forwardingEntry);
        } else if (gnmiEvent instanceof RouteTableNextHopGroupEvent event) {
            Long nextHopGroupIndex = event.getNextHopGroupIndex();
            NextHopGroup nextHopGroup = nextHopGroupIdToNextHopGroup.get(nextHopGroupIndex);
            if (nextHopGroup == null) {
                nextHopGroup = new NextHopGroup();
                nextHopGroup.setInitialImmutableValues(event);
            }
            nextHopGroup.apply(event);
            nextHopGroupIdToNextHopGroup.put(nextHopGroupIndex, nextHopGroup);
        } else if (gnmiEvent instanceof RouteTableNextHopEvent event) {
            Long nextHopIndex = event.getNextHopIndex();
            NextHop nextHop = nextHopIdToNextHop.get(nextHopIndex);
            if (nextHop == null) {
                nextHop = new NextHop();
                nextHop.setInitialImmutableValues(event);
            }
            nextHop.apply(event);
            nextHopIdToNextHop.put(nextHopIndex, nextHop);
        }
    }

    private void updateInterfaceReport(GnmiEvent gnmiEvent) throws Exception {
        if (!(gnmiEvent instanceof InterfaceEvent event)) {
            throw new IllegalArgumentException("Expected InterfaceEvent, got: " + gnmiEvent.getClass());
        }
        String interfaceName = event.getInterfaceName();
        InterfaceReport interfaceReport = interfaceNameToReport.get(interfaceName);
        if (interfaceReport == null) {
            interfaceReport = new InterfaceReport();
            interfaceReport.setInitialImmutableValues(event);
        }
        interfaceReport.apply(gnmiEvent);
        interfaceNameToReport.put(interfaceName, interfaceReport);

        // Update ifIndex lookup for fast sFlow packet mapping
        if (gnmiEvent instanceof InterfaceIfIndexEvent ifIndexEvent && ifIndexEvent.getIfIndex() != null) {
            Long ifIndex = ifIndexEvent.getIfIndex();
            Timestamped<String> current = ifIndexToName.get(ifIndex);
            Timestamped<String> updated = Timestamped.updateOrCreate(current, interfaceName, ifIndexEvent.getTimestamp());
            ifIndexToName.put(ifIndex, updated);
        }
    }

    private void updateSystemIdentity(SystemNameEvent event) throws Exception {
        SystemIdentity identity = systemIdentity.value();
        if (identity == null) {
            identity = new SystemIdentity();
        }
        identity.apply(event);
        systemIdentity.update(identity);
    }

    private void updatePlatformMetrics(GnmiEvent gnmiEvent) throws Exception {
        if (!(gnmiEvent instanceof PlatformEvent event)) {
            throw new IllegalArgumentException("Expected PlatformEvent, got: " + gnmiEvent.getClass());
        }
        String controlSlot = event.getControlSlot();
        PlatformMetrics metrics = controlSlotToPlatformMetrics.get(controlSlot);
        if (metrics == null) {
            metrics = new PlatformMetrics();
            metrics.setInitialImmutableValues(event);
        }
        metrics.apply(gnmiEvent);
        controlSlotToPlatformMetrics.put(controlSlot, metrics);
    }

    private void updateIcmpStats(IcmpStatsEvent event) throws Exception {
        String icmpType = event.getType().getValue();
        IcmpStats stats = icmpTypeToIcmpStats.get(icmpType);
        if (stats == null) {
            stats = new IcmpStats();
            stats.setInitialImmutableValues(event);
        }
        stats.apply(event);
        icmpTypeToIcmpStats.put(icmpType, stats);
    }

    private void initRouteTableStates() {
        MapStateDescriptor<String, ForwardingEntry> forwardingEntryDescriptor = new MapStateDescriptor<>(
                "prefix-to-forwarding-entry",
                Types.STRING,
                TypeInformation.of(ForwardingEntry.class)
        );
        prefixToForwardingEntry = getRuntimeContext().getMapState(forwardingEntryDescriptor);

        MapStateDescriptor<Long, NextHopGroup> nextHopGroupDescriptor = new MapStateDescriptor<>(
                "nexthopgroup-id-to-nexthopgroup",
                Types.LONG,
                TypeInformation.of(NextHopGroup.class)
        );
        nextHopGroupIdToNextHopGroup = getRuntimeContext().getMapState(nextHopGroupDescriptor);

        MapStateDescriptor<Long, NextHop> nextHopDescriptor = new MapStateDescriptor<>(
                "nexthop-id-to-nexthop",
                Types.LONG,
                TypeInformation.of(NextHop.class)
        );
        nextHopIdToNextHop = getRuntimeContext().getMapState(nextHopDescriptor);
    }

    private void initInterfaceReportState() {
        MapStateDescriptor<String, InterfaceReport> interfaceReportDescriptor = new MapStateDescriptor<>(
                "interface-name-to-report",
                Types.STRING,
                TypeInformation.of(InterfaceReport.class)
        );
        interfaceNameToReport = getRuntimeContext().getMapState(interfaceReportDescriptor);
    }

    private void initIfIndexLookupState() {
        MapStateDescriptor<Long, Timestamped<String>> ifIndexLookupDescriptor = new MapStateDescriptor<>(
                "ifindex-to-interface-name",
                Types.LONG,
                TypeInformation.of(new TypeHint<Timestamped<String>>() {})
        );
        ifIndexToName = getRuntimeContext().getMapState(ifIndexLookupDescriptor);
    }

    private void initSystemIdentityState() {
        ValueStateDescriptor<SystemIdentity> systemIdentityDescriptor = new ValueStateDescriptor<>(
                "system-identity",
                TypeInformation.of(SystemIdentity.class)
        );
        systemIdentity = getRuntimeContext().getState(systemIdentityDescriptor);
    }

    private void initPlatformMetricsState() {
        MapStateDescriptor<String, PlatformMetrics> platformMetricsDescriptor = new MapStateDescriptor<>(
                "control-slot-to-platform-metrics",
                Types.STRING,
                TypeInformation.of(PlatformMetrics.class)
        );
        controlSlotToPlatformMetrics = getRuntimeContext().getMapState(platformMetricsDescriptor);
    }

    private void initIcmpStatsState() {
        MapStateDescriptor<String, IcmpStats> icmpStatsDescriptor = new MapStateDescriptor<>(
                "icmp-type-to-icmp-stats",
                Types.STRING,
                TypeInformation.of(IcmpStats.class)
        );
        icmpTypeToIcmpStats = getRuntimeContext().getMapState(icmpStatsDescriptor);
    }
}
