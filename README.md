# RoverBed — Autonomous Hospital Transport Fleet & Formally Verified Traffic Engine

> **Portfolio Showcase (`v4.5` OT Edge + `v1.2` DMZ Data Platform)**  
> Source repositories (`RoverBed` OT simulation/control & `RoverBed-Data` DMZ analytics platform) are kept private. This public repository presents the verified architecture, formal proofs summary, live telemetry screenshots, and benchmark results.

RoverBed is an end-to-end autonomous hospital bed and logistics transport platform combining:
- **Purdue-Model Dual-Host Architecture** separating safety-critical OT simulation & supervisory HMI (Levels 0–2) from an outbound-only PHI-scrubbed DMZ streaming & analytics platform (Levels 3.5–4).
- **Formally Verified Safety & Traffic Arbitration** in **Lean 4 (`v4.37.1`)** (zero-Mathlib, zero-`sorry`) mirrored 1:1 in the runtime Python traffic arbitrator and ingestion pipeline.
- **Multi-Floor Hospital Digital Twin** with 8 isolated bed agents (5 `PATIENT` + 3 `LOGISTICS`), 16 dynamic staff/patient actors, an autonomous Nurse Workflow Engine, holonomic teleoperation, and multiplexed 4-way synthetic/Gazebo camera feeds.

---

## Live System Screenshots

### Floor 2 — Acute & Emergency Wing (`36m × 30m`, 8 Beds, Nurse AI ON)
![RoverBed v4.5 Floor 2 Operations Console](assets/floor2_ops.png)

### Floor 3 — Surgical & Inpatient Wing (`48m × 36m`, Intersection Mutex & Obstacle Blocking)
![RoverBed v4.5 Floor 3 Surgical Wing and Mutex Zones](assets/floor3_mutex.png)

### Multiplexed 4-Way Camera Quad & Holonomic Teleoperation Controls
![RoverBed v4.5 Live 4-Way Camera Quad and Manual Controls](assets/camera_quad.png)

### Outbound-Only DMZ Kafka Topics (`rovex-dmz`)
Live DMZ Kafka UI topics view capturing real-time message throughput across all four PHI-scrubbed streams.

![RoverBed DMZ Kafka Topics](assets/kafka_ui.png)

---

## Data Platform & Medallion Lakehouse

The **DMZ / Robotics Data Platform** turns outbound-only, PHI-scrubbed fleet streams into real-time operational historians, partitioned Snappy Parquet lakehouse tiers, and strictly read-only BI dashboards.

```mermaid
flowchart LR
    K["Kafka DMZ Broker\n(bed.telemetry.v1 Protobuf · bed.audit.v1\nbed.diagnostics.v1 · bed.commands.mirror.v1)"]
    TS["TimescaleDB + PostGIS\n(39 hospital zones · JSONB payloads\ncontinuous aggregates · grafana_ro read-only role)"]
    SPARK["PySpark ETL\n(medallion transforms · floor_id/date partitioning)"]
    MINIO["MinIO Object Storage\n(rovex-bronze · rovex-silver · rovex-gold\npartitioned Snappy Parquet)"]
    GF["Grafana BI v3 (:3001)\n(read-only grafana_ro)"]
    KUI["Kafka UI (:8080)"]

    K --> TS
    K --> SPARK
    K --> KUI
    SPARK --> MINIO
    TS --> GF
```

### Grafana BI v3 — Fleet Ops & SLA (`fleet_ops_sla`, 11 Panels)
Real-time KPIs, battery/speed trajectories, active fleet split by floor and bed type (`PATIENT` vs. `LOGISTICS`), per-floor summary metrics, and cargo breakdown across all 8 beds.

![RoverBed Grafana BI v3 Fleet Ops and SLA](assets/grafana_fleet_overview.png)

### Grafana BI v3 — Safety & Rare Failures (`safety_rare_failures`, 13 Panels)
Emergency brake & near-miss timelines, blocking stops by obstacle class (`wall`, `person`, `bed`, `lidar_hit`), live Nurse AI activity (`v_nurse_ai_activity`), and diagnostics breakdown (`v_diagnostics_summary`).

![RoverBed Grafana BI v3 Safety and Rare Failures](assets/grafana_safety_blocking.png)

### Grafana BI v3 — Pipeline & Storage Health (`pipeline_storage_health`, 10 Panels)
Sustained ingestion throughput (`msg/s`), `p50`/`p99` end-to-edge latency, planned-vs-actual route efficiency, and the defense-in-depth PII rejection gate log.

![RoverBed Grafana BI v3 Pipeline and Storage Health](assets/grafana_pipeline_health.png)

### MinIO Medallion Lakehouse (`rovex-bronze`, `rovex-silver`, `rovex-gold`)
Partitioned Snappy Parquet object storage (`floor_id=.../date=...`) managed by PySpark ETL across bronze, silver, and gold tiers.

![RoverBed MinIO Medallion Lakehouse Buckets](assets/lakehouse_overview.png)

---

## Environment Separation (OT vs. DMZ / Data Platform)

RoverBed enforces a strict **Purdue Model** boundary between the two environments:

- **OT / Simulation & Edge Control Plane (Purdue Levels 0–2):** Hosts the multi-floor digital twin, isolated per-bed control loops, E-Stop latch, manual override deadman lease, local supervisory HMI, and outbound edge PHI redaction.
- **DMZ / Robotics Data Platform (Purdue Levels 3.5–4):** Hosts the Kafka DMZ broker, TimescaleDB + PostGIS historian, PySpark medallion ETL, MinIO Snappy Parquet lakehouse, Kafka UI, and strictly read-only Grafana BI v3 (`grafana_ro`).
- **Strictly One-Way Outbound Streaming:** Telemetry, PHI-scrubbed audit events, diagnostics, and async command mirrors flow exclusively outbound from the OT / Simulation & Edge Control Plane into the DMZ broker.
- **Zero Downward Command Path:** No analytics service, lakehouse job, database role, or BI dashboard can send control signals into the fleet—`cmd_vel`, dispatch, and E-Stop resets never cross from the DMZ / Robotics Data Platform back down to the OT / Simulation & Edge Control Plane.
- **Independent Lifecycles:** Each environment maintains its own repository, semantic versioning, container stack, and deployment cadence so analytical updates never interrupt safety-critical edge control.

---

## Purdue Model Dual-Host Architecture

All control paths remain strictly local to the OT Edge host (Levels 0–2). The DMZ Data Platform (Levels 3.5–4) receives **outbound-only, PHI-scrubbed** Protobuf and JSON streams with zero inbound control path back to OT actuators.

```mermaid
flowchart LR
    subgraph OT["OT Edge Host — Purdue Levels 0–2 (Autonomous Control & HMI)"]
        direction TB
        L0["Level 0: Multi-Floor World Sim\n(floor_2 36×30m · floor_3 48×36m · 16 Actors · Nurse AI · Traffic Mutex)"]
        L1["Level 1: 8 Isolated Bed Agents\n(bed_01–05 PATIENT · bed_06–08 LOGISTICS · 10 Hz Kinematics · SIS E-Stop)"]
        L2["Level 2: Supervisory Ops API & 3-Col HMI\n(WS /ws/fleet · WS /ws/cameras/{bed_id} · Holonomic Teleop · Edge PHI Scrubber)"]
        L0 <--> L1
        L1 <--> L2
        L0 <--> L2
    end

    subgraph DMZ["DMZ / Data Platform Host — Purdue Levels 3.5–4 (Read-Only Analytics)"]
        direction TB
        K["Level 3.5: Kafka DMZ Broker\n(bed.telemetry.v1 · bed.audit.v1 · bed.diagnostics.v1 · bed.commands.mirror.v1)"]
        ING["Level 4: Telemetry Consumer & Validators\n(Append-Only Audit · Reboot-Safe Sequence Check)"]
        TS["Level 4: TimescaleDB + PostGIS\n(Spatial Zones · Fleet History · Compliance Logs)"]
        OBJ["Level 4: MinIO Object Storage\n(MCAP Sensor Chunks · Retention Policies)"]
        BI["Level 4: Grafana BI v3 & Kafka UI\n(Fleet KPIs · Latency · Throughput Dashboards)"]
        K --> ING
        ING --> TS
        ING --> OBJ
        TS --> BI
        K --> BI
    end

    L1 -- "Outbound-only 4 Hz Protobuf\n& PHI-scrubbed Audit/Diag" --> K
    L2 -- "Outbound-only Async\nCommand Mirror" --> K
```

---

## DMZ Streaming Topics (Outbound-Only, PHI-Scrubbed)

| Topic | Payload Format | Purpose |
| :--- | :--- | :--- |
| `bed.telemetry.v1` | Protobuf (`rovex.fleet.v1.BedTelemetry`) | Continuous 4 Hz per-bed pose, holonomic velocity, battery, 360° obstacle clearance, `planned_route`, signal light, and audio cue state |
| `bed.audit.v1` | PHI-scrubbed JSON | Safety & operational audit trail (dispatches, E-Stop latch/reset, manual lease acquire/release, obstacle blocks, Nurse AI actions) |
| `bed.diagnostics.v1` | PHI-scrubbed JSON | Edge health telemetry (deadman lease trips, deadlock yields, stuck recovery events, sensor status) |
| `bed.commands.mirror.v1` | Protobuf (`rovex.fleet.v1.BedCommand`) | Read-only mirror of local OT supervisory commands for historical replay and BI correlation |

---

## Key Capabilities

- **Multi-Floor Hospital Architecture:**
  - **`floor_2` — Acute & Emergency Wing (`36m × 30m`, 16 zones):** 4.0m corridors, 2.4m doorways, Central Nurse Station (`NS-201`), Elevator Lobby (`ELV-201`), clinical suites (`ER-101/102`, `RAD-201`, `ICU-401`, `OR-301`), central intersection (`INT-MAIN`), and 8 recessed bed bays (`CHG-01..05`, `SUP-01..03`).
  - **`floor_3` — Surgical & Inpatient Wing (`48m × 36m`, 23 zones):** Dual cross-corridors, Nurse Station (`NS-301`), Elevator Lobby (`ELV-301`), surgical/ICU/ward/lab suites, spine mutex zones (`BNK-301`, `INT-301`, `INT-302`), and 8 recessed bed bays (`CHG-301..305`, `SUP-301..303`).
- **8 Isolated Bed Agents:**
  - 5 `PATIENT` beds (`bed_01`–`bed_05`) with patient-conscious speed governance.
  - 3 `LOGISTICS` supply beds (`bed_06`–`bed_08`) carrying distinct cargo (`Sterile Surgical Packs`, `Pharmacy & IV Cart`, `Lab Specimen Transfer`).
- **Two-Lane Navigation, Gap Passing & Anti-Clipping Physics:**
  - Segment-based two-lane right-hand driving with smooth `1.8m` taper near turns and doorways.
  - Local open-space gap-finder with `2.5s` side-commitment hysteresis, backtrack waypoint pruning, and rolling `2.5s` stuck recovery.
  - Unified hard anti-clipping collision physics across beds, walking staff/patients, and walls (`0` clipping violations in both autonomous and manual modes).
- **16 Dynamic Actors & Autonomous Nurse Workflow Engine:**
  - 8 walking nurses/patients per floor (`N1`–`N5` + `P1`–`P3` on `floor_2`; `N6`–`N10` + `P4`–`P6` on `floor_3`) with asymmetric shoulder yielding around beds.
  - Toggleable **Nurse AI** (`ON` / `OFF`) that walks nurses to side-of-bed interaction points (`CHECKING`, `DISPATCHING`, `RESTOCKING`, `ESCORTING`) and invokes real built-in supervisory API endpoints while honoring all safety locks.
- **Safety-Instrumented Controls & Operator Experience:**
  - Single-writer manual override lock (`409 Conflict` for competing operators), `1000 ms` deadman velocity lease, and E-Stop precedence (`423 Locked` on all motion/dispatch while latched).
  - Chorded holonomic teleoperation (`W+A/D`, `S+A/D`, `Q/E` lateral strafe) over WebSocket.
  - Multiplexed 4-way camera streaming (`WS /ws/cameras/{bed_id}`) with fast CPU raycasted synthetic fallback when headless Gazebo is offline.
  - Synthesized Web Audio API operational cues (`MOVING`, `ARRIVED`, `STOPPED`, `ESTOP`) with top-bar mute toggle.
  - Edge PHI redaction scrubbing patient names, MRNs, DOBs, SSNs, phone numbers, and emails before local audit buffering or DMZ publication.

---

## Formal Verification (`Lean 4 v4.37.1`)

All formal proofs are standalone, zero-Mathlib, zero-`sorry`, and verified directly with Lean 4:

- **`TelemetryValidator.lean`:** Proves sequence-number monotonicity, reboot-safe cursor resets, strict append-only audit log preservation, E-Stop precedence over dispatch/manual commands, single-writer manual lock exclusivity, and deadman lease fail-safe zeroing.
- **`TrafficRules.lean`:** Proves six runtime traffic arbitration invariants mirrored 1:1 in the edge traffic arbitrator:
  1. **Total Strict Priority Order:** Irreflexive, asymmetric, transitive, and total rank order `(isEstopClear, isManual, urgencyRank, isPatient, negBedId)` guaranteeing no two distinct beds ever mutually yield.
  2. **Intersection / Bottleneck Mutex:** At most one bed holds `ENTER` at any instant in `INT-MAIN`, `BNK-301`, `INT-301`, and `INT-302`, with bounded auto-expiring leases.
  3. **No Priority Inversion:** Highest-priority waiting bed is always admitted next when a zone frees or a lease expires.
  4. **Two-Lane Opposite-Heading Separation:** Proves `2 × d ≥ 150 cm > 2 × bedRadius (130 cm)` and safe wall clearance in `≥ 400 cm` corridors.
  5. **Safe Person-Yield Priority:** Proves person proximity inside `75 cm` strictly forces `yieldToPerson` regardless of `PATIENT`/`LOGISTICS` urgency (outranked only by `ESTOP`).
  6. **Stale / Synthetic Fleet Isolation:** Proves stale entries (`age > ttl`) and unregistered synthetic load-test beds are excluded from the live supervisory fleet by default.

---

## Verified Metrics (`v4.5` OT + `v1.2` DMZ)

| Verification Suite / Benchmark | Result | Scope |
| :--- | :--- | :--- |
| Lean 4 `TrafficRules.lean` (`v4.37.1`) | **PASS (0 errors, 0 `sorry`)** | 6 formal traffic theorem families + `#eval` vectors |
| Lean 4 `TelemetryValidator.lean` (`v4.37.1`) | **PASS (0 errors, 0 `sorry`)** | Ingestion, audit append-only, E-Stop & lock theorems |
| `test_traffic_rules.py` | **13 / 13 PASS** | 1:1 Python parity with Lean 4 traffic rules & mutex |
| `test_phi_scrubber.py` | **4 / 4 PASS** | Edge regex + recursive dict PHI redaction |
| `test_e2e_prototype.py` | **33 / 33 PASS** | Full 8-bed, 2-floor, Nurse AI, PHI & safety integration |
| Live 4-Way Camera Feeds | **32 / 32 `200 OK` JPEG** | All 8 beds × 4 directions (`front`, `rear`, `left`, `right`) |
| 60-Tick Zero-Clipping & Smoothness (`floor_2` & `floor_3`) | **0 violations, 0 circling** | `bw=0, bb=0, aw=0, ab=0`, `wall_blocks=0`, `stuck_actors=0` |
| 4-Bed Simultaneous Convergence (`INT-MAIN` & `BNK-301`) | **0 mutex violations** | `≤ 1` owner at all times, zero deadlock, zero clipping |
| DMZ Streaming Benchmark (25 beds @ `5.0 Hz`) | **`129.8 msg/s` sustained** | Outbound Protobuf telemetry through DMZ Kafka → TimescaleDB |

---

## Tech Stack

- **OT Edge & Simulation:** Python 3.12 (`uv`), FastAPI, Uvicorn, WebSockets, Protobuf (`proto3`), Pillow (synthetic raycasted 4-way cameras), ROS 2 Jazzy / Gazebo Harmonic (optional 3D physics backend), Docker Compose
- **Formal Verification:** Lean 4 (`v4.37.1`, zero-Mathlib)
- **DMZ Streaming & Data Platform:** Apache Kafka, Kafka UI, TimescaleDB + PostGIS, MinIO (MCAP sensor storage), Grafana BI v3
- **Supervisory HMI:** Zero-build HTML5 Canvas, WebSockets, Web Audio API
