# Stream Processing–Based Network Digital Twin

An event-driven Network Digital Twin (NDT) prototype built on **Apache Kafka** and **Apache Flink**, exploring how stateful stream processing can continuously represent network state, behavior, and real network traffic, with scalability as a core design goal.

Developed as part of my Master's thesis, *Exploring the Potential of Stream Processing Platforms for Implementing Network Digital Twins*.

> [!NOTE]
> **Project status:** Research prototype (proof of concept) demonstrating the core mechanisms of the proposed architecture.
> See [Implementation Scope](#implementation-scope) for details.

## Overview

A **Network Digital Twin (NDT)** is a digital representation of a real network that continuously reflects its state and behavior. It can support network management throughout the network lifecycle through monitoring, traffic analysis, troubleshooting, and risk-free what-if analyses.

Building NDTs for large and dynamic networks poses several challenges. This project focuses on two of them:

- **Scalability:** As networks grow in size, complexity, and dynamics, they generate increasing volumes of heterogeneous data. The digital twin must be able to process this data and keep its representation up to date.
- **Traffic representation:** Reproducing actual network traffic at packet level is impractical at scale. Real traffic data provides valuable insights into network behavior, yet its integration into NDTs has received relatively little attention in existing approaches.

This project explores whether **stream processing**, a paradigm designed for scalable, real-time processing of large data streams, can serve as the *core* of an NDT rather than merely as a mechanism for data transport or analytics.

The goal is to enable scalable, continuously updated network representations that integrate real traffic data at an appropriate level of abstraction.

## Key Ideas

The following concepts characterize the proposed architecture:

- **Stream processing as the core of the NDT.** Network elements, their state, and selected aspects of their behavior are modeled directly within a stream processing engine (Apache Flink) rather than in an external model fed by a streaming pipeline.

- **Virtual network elements instead of emulated devices.** Network devices are represented as lightweight logical entities consisting of state and processing logic. Flink's keyed state model enables their independent state management and distributed processing without requiring a dedicated VM or container for each virtual network element.

- **Real traffic as microflows.** Rather than reproducing individual packets, real network traffic is represented through so-called microflows: time-bounded, high-level descriptions of network flows derived from sampled packet metadata. This abstraction retains relevant traffic characteristics while reducing processing requirements, enabling the scalable integration of real network traffic into the digital twin.

- **Virtual links through event-driven communication.** Virtual network elements exchange events through a shared Kafka topic that the stream processing engine both writes to and consumes from. This enables logical connections between virtual network elements regardless of their distribution across processing instances.

- **Network behavior at flow level.** Microflows are propagated between virtual network elements to reproduce how traffic travels through the network at an abstract level. Combined with continuously maintained network state, this provides a foundation for network-wide traffic analysis and what-if scenarios.

## Architecture

The architecture follows a layered, event-driven design. Incoming network events are processed continuously and incrementally to maintain the state of the digital twin. The separation of data collection, event distribution, and stateful processing reduces coupling and supports scalability, robustness, and extensibility.

Rather than aiming for a one-to-one reproduction of the reference network, the architecture deliberately uses abstraction to balance fidelity and scalability.

<p align="center">
  <a href="docs/img/architecture-overview.png">
    <img src="docs/img/architecture-overview.png" alt="Layered Network Digital Twin architecture" width="350">
  </a>
</p>

| Layer | Responsibility | Technology |
|---|---|---|
| **NDT layer** | Logical representation of the reference network, consisting of virtual network elements and links | — |
| **Stream processing layer** | Stateful network representation, traffic abstraction, network behavior modeling, and analyses | Apache Flink |
| **Streaming layer** | Scalable event delivery, buffering, and internal communication | Apache Kafka |
| **Data collection layer** | Collection of network state and traffic information | gNMIc, GoFlow2 |
| **Network layer** | Reference network providing state and traffic information through management and monitoring interfaces | gNMI, sFlow |

The NDT layer is a conceptual view of the network modeled within the stream processing layer, not a separate technical component.

## How It Works

Expand a section for details.

<details>
<summary><strong>1. Data Collection and Ingestion</strong></summary>

Four types of state information are collected and grouped into three data classes according to their characteristics, dynamics, and data volumes. Configuration and topology form one class because their characteristics are similar.

| Data class | Collection strategy | Protocol / Collector |
|---|---|---|
| Configuration & topology | Initial state followed by change-based updates | gNMI / gNMIc |
| Monitoring | Periodic sampling | gNMI / gNMIc |
| Traffic | Statistical packet sampling and metadata extraction | sFlow / GoFlow2 |

Configuration and topology data typically change infrequently but provide essential context for interpreting other network information. Monitoring data reflects the operational condition of the network, while traffic data provides insights into actual network behavior.

Collected events carry a **node ID** and a **timestamp**, allowing them to be associated with the corresponding network element and its temporal context.

</details>

<details>
<summary><strong>2. Event Streaming</strong></summary>

Apache Kafka forms the streaming layer, decoupling data collection from processing and providing persistent, partitioned event streams.

Separate topics are used for different types of network information. Each topic can be partitioned independently, allowing the degree of parallelism to be adjusted according to the characteristics and data volume of the respective data class. For example, high-volume traffic data may require a higher degree of parallelism than infrequent configuration updates.

This also helps prevent infrequent but important state changes from being queued behind large volumes of traffic data within the same topic.

Kafka's ability to distribute partitions across multiple brokers provides the foundation for horizontal scaling of the streaming layer.

</details>

<details>
<summary><strong>3. Traffic Abstraction through Microflows</strong></summary>

Reproducing network traffic at packet level would impose substantial processing and resource requirements. Statistical packet sampling reduces the data volume, but individual packet samples still provide only isolated observations of network traffic.

To address this, sampled traffic data is aggregated into **microflows**.

A microflow represents a time-bounded segment of a network flow rather than its entire lifetime. Samples belonging to the same flow at a given network element are aggregated within configurable time windows, allowing flow information to be processed continuously without waiting for a flow to terminate.

Traffic metrics, such as packet counts and traffic volume, are estimated based on the sampling rate.

A microflow retains relevant traffic characteristics, including:

- Flow identifiers, such as the IP five-tuple
- Estimated packet counts and traffic volume
- Ingress and egress interfaces
- Temporal information

Only traffic metadata is retained, not packet payloads.

Rather than reproducing individual packets, microflows provide a high-level description of real network traffic and its characteristics. These descriptions are represented as events that can be processed and propagated between virtual network elements.

This abstraction enables the integration of real network traffic into the digital twin while trading packet-level fidelity for scalability.

</details>

<details>
<summary><strong>4. Virtual Network Elements</strong></summary>

Instead of running individual emulated router instances, the architecture represents network devices as **Virtual Network Elements (VNEs)** directly within the stream processing engine.

A virtual network element consists of:

- **State:** The continuously maintained representation of a network element.
- **Processing logic:** Logic that updates the state, models selected network functions, and performs analyses based on the available information.

Events associated with the same network element are assigned to the same processing context through partitioning by node ID.

Apache Flink's keyed state model enables the state of individual network elements to be maintained independently. Multiple virtual network elements can be handled by the same processing unit (a Flink subtask), while state and processing workloads are distributed across parallel processing units.

Virtual network elements are created dynamically as new node IDs are introduced through incoming events.

Different classes of network information come together within the virtual network element, including configuration, forwarding information, monitoring metrics, and traffic data.

The maintained network state serves not only to represent the network element itself but also provides context for network functions and analyses.

</details>

<details>
<summary><strong>5. Virtual Links and Internal Communication</strong></summary>

Individual virtual network elements alone do not form a connected representation of a network. They must also be able to interact with each other.

This is achieved through a shared Kafka topic that serves as an internal communication channel.

<p align="center">
  <a href="docs/img/virtual-links-loop.png">
    <img src="docs/img/virtual-links-loop.png" alt="Event-driven communication between virtual network elements" width="400">
  </a>
</p>

Communication between virtual network elements works as follows:

1. A virtual network element generates an event addressed to the node ID of another network element. The target node ID can be determined using the available topology information.
2. The event is published to the shared communication topic.
3. The stream processing engine consumes the event and assigns it to the destination virtual network element through partitioning by node ID, like any other event.

Because the stream processing engine both writes to and consumes from the topic, a processing loop emerges.

No dedicated topic or link instance is created per connection. A single shared topic serves all virtual network elements, regardless of which processing units host them, so the connections between them are purely logical.

These logical connections constitute the **virtual links** of the digital twin.

</details>

<details>
<summary><strong>6. Flow-Level Traffic Modeling</strong></summary>

A microflow initially represents a local observation of traffic at an individual router. By itself, it does not describe how the corresponding traffic travels through the network.

By propagating microflows between virtual network elements over virtual links, the architecture enables an abstract reproduction of network traffic at flow level rather than packet level.

A central aspect of this mechanism is determining the next hop of a microflow.

The architecture distinguishes between two forwarding approaches:

#### Observation-Based Forwarding

The next hop is determined from the forwarding behavior observed in the reference network.

The egress interface contained in a microflow is combined with the available topology information to identify the neighboring network element.

This allows the digital twin to follow the forwarding decisions actually made in the reference network without reproducing the complete forwarding logic of individual routers.

#### State-Based Forwarding

The next hop is determined from routing and forwarding information maintained within the virtual network element, rather than from the observed egress interface.

This decouples forwarding decisions within the digital twin from those observed in the reference network.

By modifying forwarding information within the twin, alternative forwarding decisions can be evaluated to investigate their potential effects on traffic flows and, through them, on the network itself.

This provides the foundation for what-if analyses.

</details>

## Technology Stack

| Technology | Purpose |
|---|---|
| [Java](https://openjdk.org/) | Application and processing logic |
| [Apache Flink](https://flink.apache.org/) | Distributed, stateful stream processing |
| [Apache Kafka](https://kafka.apache.org/) | Event streaming and internal communication |
| [gNMI](https://github.com/openconfig/gnmi) / [gNMIc](https://gnmic.openconfig.net/) | Collection of configuration, topology, and monitoring data |
| [sFlow](https://sflow.org/) / [GoFlow2](https://github.com/netsampler/goflow2) | Collection of sampled traffic data |
| [Containerlab](https://containerlab.dev/) | Deployment and management of the reference network |
| [Nokia SR Linux](https://learn.srlinux.dev/) | Network operating system of the reference routers |
| [Docker](https://www.docker.com/) / Docker Compose | Containerized infrastructure and service orchestration |
| [Apache Maven](https://maven.apache.org/) | Build and dependency management |
| [Kafka UI](https://github.com/provectus/kafka-ui) | Inspection of Kafka topics and events |

## Prototype Implementation

The prototype serves as a proof of concept for the proposed architecture. Its primary purpose is to demonstrate the fundamental architectural mechanisms rather than to provide a feature-complete Network Digital Twin.

The prototype environment consists of two main components:

- **Reference network:** A containerized network lab deployed using Containerlab, serving as the source of network state and real traffic data.
- **NDT platform:** A Docker Compose-based deployment of the data collection, streaming, and stream processing infrastructure that implements the digital twin.

### Reference Network

The reference network consists of four Nokia SR Linux routers (`srl1`–`srl4`) and two Linux hosts (`lnx1` and `lnx2`), deployed using Containerlab.

Two alternative paths connect `srl1` and `srl4`, one via `srl2` and one via `srl3`.

<p align="center">
  <a href="docs/img/reference-network-topology.png">
    <img src="docs/img/reference-network-topology.png" alt="Reference network topology" width="600">
  </a>
</p>

The hosts can generate network traffic, while the routers provide configuration, topology, monitoring, and traffic information that is continuously collected and processed by the digital twin.

### NDT Platform

The data collection, streaming, and stream processing infrastructure is deployed using Docker Compose.

It consists of Apache Kafka, Apache Flink with its JobManager and TaskManager services, gNMIc, GoFlow2, and supporting services for topic initialization and inspection.

<p align="center">
  <a href="docs/img/docker-compose-overview.png">
    <img src="docs/img/docker-compose-overview.png" alt="Docker Compose deployment architecture" width="600">
  </a>
</p>

### Stream Processing Application

The core of the NDT platform is a Java application built using the Apache Flink DataStream API.

Device-specific information is maintained using Flink's keyed state. A global network topology is maintained separately, broadcast to the parallel subtasks responsible for virtual network element processing, and stored in Flink's broadcast state. This allows virtual network elements to access topology information during processing, for example to resolve neighboring devices.

Sampled traffic data is aggregated into microflows using event-time windows and watermarks. The resulting microflow events are processed alongside other network events within the virtual network elements.

The structure of the application, including its parallel processing operators, is shown in the Flink job graph below.

<p align="center">
  <a href="docs/img/flink-job-graph.png">
    <img src="docs/img/flink-job-graph.png" alt="Flink job graph of the stream processing application" width="600">
  </a>
</p>

### Implementation Scope

The prototype implements the following fundamental mechanisms:

- Continuous collection and processing of heterogeneous network data.
- Stateful representation of individual network elements.
- Construction and maintenance of network topology information.
- Integration of forwarding and monitoring information.
- Window-based aggregation of sampled traffic data into microflows.
- Stateful tracking of traffic flows.
- Observation-based next-hop resolution.
- Event-driven communication between virtual network elements.

The communication mechanism is demonstrated through virtual hop events that are generated, transmitted, received, and logged by the corresponding virtual network elements.

Further processing of received virtual hop events, complete multi-hop traffic modeling, and state-based forwarding remain subject to future implementation.

## Repository Structure

| Directory | Description |
|---|---|
| `ndt-core/` | Java-based stream processing application |
| `infrastructure/` | Docker Compose deployment and collector configurations |
| `labs/` | Containerlab topology and network device configurations |
| `docs/` | Documentation and architecture diagrams |

## Getting Started

Follow the steps below to deploy the reference network, start the NDT platform, and submit the stream processing application.

### Prerequisites

- Linux host or Linux virtual machine
- [Git](https://git-scm.com/)
- [Docker Engine](https://docs.docker.com/engine/install/)
- [Docker Compose](https://docs.docker.com/compose/install/)
- [Containerlab](https://containerlab.dev/install/)
- [Java Development Kit (JDK) 17](https://adoptium.net/temurin/releases/?version=17)
- [Apache Maven](https://maven.apache.org/)

Sufficient CPU and memory resources are required to run the reference network and the NDT platform simultaneously. Internet access is required to download container images and dependencies.

### 1. Clone the Repository

```bash
git clone https://github.com/kvn299/ndt-streaming-prototype.git
cd ndt-streaming-prototype
```

All subsequent commands are executed from the repository root unless stated otherwise.

### 2. Build the Stream Processing Application

```bash
(cd ndt-core && mvn clean package)
```

This generates the application artifact at:

`ndt-core/target/ndt-core-1.0-SNAPSHOT.jar`

The JAR file is made available to the Flink JobManager through a Docker volume mount.

### 3. Deploy the Reference Network

```bash
(cd labs && sudo clab deploy -t dev.clab.yml)
```

The reference network must be deployed before the NDT platform, as the platform uses the management network created by Containerlab.

### 4. Deploy the NDT Platform

```bash
(cd infrastructure && docker compose up -d)
```

The collectors automatically connect to the reference network and publish the collected data to the corresponding Kafka topics.

Check the status of the services:

```bash
(cd infrastructure && docker compose ps)
```

### 5. Start the Stream Processing Job

Once the infrastructure is ready, submit the NDT application to the Flink cluster:

```bash
docker exec flink-jobmanager \
  /opt/flink/bin/flink run --detached \
  /opt/flink/usrlib/ndt-core-1.0-SNAPSHOT.jar
```

The application starts consuming network events from Kafka and continuously builds and updates the state of the digital twin.

### 6. Access the Web Interfaces

When running the platform locally, the following web interfaces are available:

| Interface | URL | Purpose |
|---|---|---|
| Kafka UI | [localhost:8080](http://localhost:8080) | Inspect Kafka topics, partitions, and events |
| Flink Web UI | [localhost:8081](http://localhost:8081) | Monitor the running Flink job, processing operators, and runtime metrics |

## Demo Scenario

This scenario demonstrates the integration of real network traffic into the digital twin, observation-based next-hop resolution, and event-driven communication between virtual network elements.

Before starting the demo, ensure that the Flink job is running and the initial network state has been collected and processed.

### 1. Monitor Virtual Hop Events

Open a separate terminal at the repository root and follow the Flink TaskManager logs, filtering for received virtual hop events:

```bash
(cd infrastructure && docker compose logs -f flink-taskmanager) \
  | grep --line-buffered "VHE received:"
```

### 2. Generate Network Traffic

In another terminal, generate traffic from `lnx1` to `lnx2` using iperf3:

```bash
docker exec -it lnx1 iperf3 -c 192.168.20.2 -t 30
```

The Linux hosts are automatically configured with iperf3 during the deployment of the reference network.

### 3. Observe Event Processing

The generated traffic triggers the following processing steps:

1. Routers export sampled packet metadata via sFlow.
2. GoFlow2 collects the samples and publishes them to Kafka.
3. Flink aggregates the samples into microflows.
4. Microflows are assigned to the corresponding virtual network elements and processed in the context of their maintained network state.
5. The observed egress interface and available topology information are used to resolve the next hop.
6. Virtual hop events are generated and published to the internal communication topic.
7. Flink consumes the events, assigns them to the destination virtual network elements, and logs their reception.

The received virtual hop events become visible in the TaskManager logs, demonstrating communication between virtual network elements based on observed network traffic.

Kafka UI can additionally be used to inspect the collected network data and the generated virtual hop events.

<!-- TODO: Add actual virtual hop event log output for "### Example Output" -->

## Shutting Down the Environment

Stop the NDT platform:

```bash
(cd infrastructure && docker compose down --remove-orphans)
```

To also remove persisted data stored in Compose-managed volumes, use the following command instead:

```bash
(cd infrastructure && docker compose down -v --remove-orphans)
```

Then destroy the reference network:

```bash
(cd labs && sudo clab destroy --cleanup -t dev.clab.yml)
```

## Potential Applications

By combining continuously maintained network state with an abstract representation of real traffic, the architecture provides a foundation for applications such as:

- Traffic composition analysis
- Network-wide traffic analysis
- Flow-level path analysis
- Context-aware monitoring and troubleshooting
- What-if analyses

### What-If Traffic Engineering (Conceptual Use Case)

One potential application is evaluating alternative forwarding decisions before applying them to the reference network.

Consider a scenario in which a network path experiences high utilization while an alternative path has available capacity.

By modifying forwarding information within the digital twin, selected microflows could be redirected through the alternative path. Aggregating the corresponding traffic volumes and relating them to known link capacities would allow hypothetical link utilization to be estimated.

This could help assess whether a change would improve traffic distribution without affecting the reference network itself.

This use case was explored conceptually as part of the thesis and illustrates the potential of the proposed architecture. It is not implemented in the current prototype.

## Evaluation & Design Trade-offs

The proposed architecture was evaluated qualitatively with respect to key requirements of Network Digital Twins.

| Criterion | Assessment | Architectural potential | Limitations and trade-offs |
|---|---|---|---|
| **Scalability & throughput** | Strongly supported | Horizontal scaling along the whole pipeline, parallel processing, and lightweight network and traffic representations | Parallelism is limited by the number of network elements; device-level hotspots; infrastructure and operations overhead for small networks |
| **Level of detail** | Limited by design | Integration of network state and real traffic characteristics | No packet-level reproduction or complete device emulation; short or low-volume flows may be missed by sampling |
| **Timeliness** | High | Continuous and incremental state updates | No strict real-time guarantees: depends on collection intervals, aggregation windows, processing delays, and system load |
| **Temporal coherence** | Supported, not guaranteed | Event timestamps, event-time processing, watermarks, and time-dependent state representation | Late events may be incorrectly associated with network state; higher temporal coherence comes at the cost of latency, memory requirements, and complexity |
| **Flexibility & extensibility** | Supported, not plug-and-play | Decoupled layers, uniform event schemas, and adaptable processing logic | Additional device types, functions, and analyses require implementation effort |

### Positioning Compared to Related Work

Based on the qualitative evaluation and the approaches examined in the thesis, the proposed architecture occupies a middle ground between device-level emulation and more abstract network models.

- **Scalability:** Greater potential for scalability than emulation-based NDTs, particularly due to the lightweight representation of network elements and the abstraction of network traffic as microflows.
- **Level of detail / functional realism:** Lower than emulation-based NDTs, but higher than the examined simulation-based, formal, and ML-based approaches, as selected network functions and aspects of network behavior are explicitly modeled.
- **Timeliness and dynamics:** Higher than the examined simulation-based, formal, and ML-based approaches due to the continuous and incremental integration of network state changes rather than relying on snapshots or updates on demand.
- **Real traffic data:** At the time of the thesis, no existing NDT approach integrating real network traffic in a comparable, scalable way was identified in the literature review.

A quantitative evaluation remains subject to future work.

## Academic Background

This project was developed as part of my Master's thesis in Applied Computer Science (2026):

**Exploring the Potential of Stream Processing Platforms for Implementing Network Digital Twins**

The thesis investigates how stream processing platforms can serve as the architectural foundation of Network Digital Twins, with a particular focus on scalability, the integration of real traffic data, and the resulting potentials and limitations.

*The thesis is not yet publicly available.*

<!-- TODO: Link to the thesis, when/if publicly available. -->
<!-- TODO: license. -->
