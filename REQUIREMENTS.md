# System Requirements Specification (SRS)
## IoT-Based Smart Indoor Air Quality (IAQ) & Ventilation Control System (QNX Neutrino 8.0 SIL)

**Document Version:** 1.1 (Refined)  
**Date:** 2026-12-08  
**Course:** Ubiquitous Computing (QNX RTOS Real-Time Embedded Systems Track)  
**Target Platform:** QNX Neutrino RTOS 8.0 (`x86_64` VirtualBox SIL Target `vm1`)  
**Effective Submission Deadline:** **Sunday, 13 December 2026, 23:59** *(Portal closes Monday, 14 December 2026, 12:00 AM)*  
**Source Scope:** [`docs/project_summary_smart_iaq_ventilation_control_system.md`](docs/project_summary_smart_iaq_ventilation_control_system.md)  
**Environment Baseline:** [`docs/qnx_tech_stack_environment_setup.md`](docs/qnx_tech_stack_environment_setup.md)

---

## 1. Introduction

### 1.1 Purpose
This document specifies formal, verifiable **system-level requirements** for the **IoT-Based Smart Indoor Air Quality (IAQ) & Ventilation Control System**, implemented as a Software-in-the-Loop (SIL) multi-process, multi-threaded prototype on **QNX Neutrino RTOS (SDP 8.0)**. Requirements are prioritized using **MoSCoW** tags (`[MUST]`, `[SHOULD]`, `[COULD]`) to guide execution within the remaining 5-day sprint.

### 1.2 System Scope & SDG Alignment
The system simulates an edge-based ubiquitous computing deployment that monitors indoor environmental metrics ($\text{CO}_2$, $\text{PM}_{2.5}$, Temperature, and Relative Humidity), filters sensor noise, validates telemetry integrity across isolated QNX microkernel processes, and executes deterministic, hard real-time HVAC exhaust ventilation and emergency alarm actuation upon safety threshold breaches.

* **UN SDG Alignment:**
  * **SDG 3 (Good Health and Well-being):** Mitigates indoor pollutant exposure through deterministic ventilation response.
  * **SDG 11 (Sustainable Cities and Communities):** Supports energy-aware, context-sensitive smart-building ventilation.
* **Environmental Control Thresholds:**
  * **Hard Safety Triggers (Emergency Alarm + HVAC HIGH/MAX):** $\text{CO}_2 > 1000\text{ ppm}$ **or** $\text{PM}_{2.5} > 35\text{ }\mu\text{g/m}^3$.
  * **Soft Comfort Triggers (Context-Aware HVAC LOW, No Alarm):** Relative Humidity $> 70\%$ **or** Temperature $> 30^\circ\text{C}$ (while $\text{CO}_2$ and $\text{PM}_{2.5}$ remain within safe limits).

### 1.3 Definitions, Acronyms, and Real-Time Notation
| Term / Symbol | Definition |
| :--- | :--- |
| **SIL** | Software-in-the-Loop — simulated sensors and actuators executing natively on the QNX target (`vm1`). |
| **$T_i$** | Task period or minimum inter-arrival time (ms) for task $\tau_i$. |
| **$C_i$** | Worst-Case Execution Time (WCET) (ms or $\mu\text{s}$) measured via `ClockCycles()` and cross-checked with `CLOCK_MONOTONIC`. |
| **$D_i$** | Relative deadline (ms) within which task $\tau_i$ must complete after release/trigger. |
| **$P_i$** | QNX Neutrino fixed thread priority (higher integer = higher priority under `SCHED_FIFO`). |
| **$R_i$** | Observed Worst-Case Response Time (WCRT): **Detection-to-Actuation latency** ($t_{\text{actuation\_applied}} - t_{\text{breach\_detected}}$). |
| **$B_i$** | Blocking time (ms) waiting on a lower-priority task's shared critical section. |
| **PI** | Priority Inheritance (`PTHREAD_PRIO_INHERIT`). |
| **CRC-32** | 32-bit Cyclic Redundancy Check used to detect torn/corrupted telemetry records. |

---

## 2. System Architecture & Module Allocation

### 2.1 Multi-Process Microkernel Architecture
The system is decomposed into **three isolated QNX Neutrino processes** communicating via QNX native IPC (`name_attach`, `name_open`, `MsgSend`, `MsgReceive`, `MsgReply`, `MsgSendPulse`, `MsgDeliverEvent`), plus a host-side UDP telemetry receiver:

```text
+-----------------------------------------------------------------------+
| Process 1: sensor_node (Gan + Tan + Lee [src/sensor_node/local_drain])|
|  - co2_sensor_thr       (Periodic, T=50ms,  P=16)  [Gan]              |
|  - pm25_sensor_thr      (Periodic, T=50ms,  P=15)  [Gan]              |
|  - temp_hum_sensor_thr  (Periodic, T=100ms, P=14)  [Gan]              |
|  - Shared IAQ Ring Buffer + Latest State (Mutex / Sem in Baseline)    |
|  - actuator_ctrl_thr    (Event, D<=10ms,    P=24)  [Tan]              |
|  - watchdog_thr         (Periodic, T=200ms, P=22)  [Tan]              |
|  - local_drain_thr      (Periodic, T=100ms, P=10)  [Lee]              |
+-----------------------------------+-----------------------------------+
                                    | QNX IPC: MsgSend() / MsgSendPulse()
                                    v
+-----------------------------------------------------------------------+
| Process 2: ipc_security_broker (Alfred)                               |
|  - Named channel via name_attach("iaq_security_broker")               |
|  - Validates Auth Token + Monotonic Seq (Replay) + CRC-32             |
|  - Pushes SIGEV_PULSE via MsgDeliverEvent() on validated anomalies    |
|  - Handles _PULSE_CODE_DISCONNECT cleanly                             |
+-----------------------------------+-----------------------------------+
                                    | QNX IPC: MsgDeliverEvent() wakeup
                                    |          + MsgSend(MSG_IAQ_FETCH)
                                    v
+-----------------------------------------------------------------------+
| Process 3: telemetry_client (Lee)                                     |
|  - Pulls validated telemetry batches on pulse wakeup or 250ms timer   |
|  - Serializes JSON & streams via UDP BSD sockets (P=8, Lowest)        |
|  - Interactive CLI Fault-Injection Harness (Baseline vs. Resolution)  |
+-----------------------------------+-----------------------------------+
                                    | UDP over Host-Only Net (192.168.56.x)
                                    v
+-----------------------------------------------------------------------+
| Host Machine (Windows 11): Python UDP Dashboard / Optional GenAI      |
+-----------------------------------------------------------------------+
```

### 2.2 Architecture Decision: Priority Inversion Contention Scope
* **Selected Design (Option A — `[MUST]`):** Lee's low-priority buffer-drain thread (`local_drain_thr`, $P=10$) resides inside Process 1 in its own dedicated source module (`src/sensor_node/local_drain.c`) to preserve clean Git ownership while contending directly on the intra-process shared buffer lock with Tan's `actuator_ctrl_thr` ($P=24$) and Gan's `co2_sensor_thr` ($P=16$). This minimizes risk within the 5-day schedule.
* **Stretch Enhancement (Option B — `[COULD]`):** Migrate the shared ring buffer and lock to POSIX shared memory (`/dev/shmem` via `shm_open` + `mmap`) with `PTHREAD_PROCESS_SHARED` + `PTHREAD_PRIO_INHERIT` so priority inheritance spans Process 1 and Process 3 directly.

### 2.3 Team Ownership & Responsibility Matrix
| Member | Role | Owned Process / Source Modules | Primary QNX Primitives |
| :--- | :--- | :--- | :--- |
| **Gan** (Member 1) | Edge Sensor & Context-Awareness Lead | `src/sensor_node/sensors.c`, `filter.c`, `ring_buffer.c`: 3 periodic sensor threads, moving-average filter, producer-side CRC-32, ring buffer | `timer_create(CLOCK_MONOTONIC)`, `timer_settime()`, `pthread_mutex_t`, `MsgSendPulse()` |
| **Tan** (Member 2) | Hard Real-Time Actuator & Safety Lead | `src/sensor_node/actuator.c`, `watchdog.c`: `actuator_ctrl_thr`, `watchdog_thr`, `ClockCycles()` / `CLOCK_MONOTONIC` timing logger | `SCHED_FIFO`, `pthread_cond_timedwait()`, `PTHREAD_PRIO_INHERIT`, `ClockCycles()` |
| **Alfred** (Member 3) | QNX IPC & Security Gateway Lead | `src/broker/ipc_security_broker.c`: named IPC server, auth-token, replay & CRC-32 verifier, event router | `name_attach()`, `MsgReceive()`, `MsgReply()`, `MsgDeliverEvent()`, `_PULSE_CODE_DISCONNECT` |
| **Lee** (Member 4) | Analytics, Offloader & Fault-Injection Lead | `src/sensor_node/local_drain.c`, `src/client/telemetry_client.c`, `host/udp_dashboard.py`: low-prio drain, UDP JSON offloader, CLI fault harness | `name_open()`, `MsgSend()`, BSD UDP sockets, scripted fault triggers |

---

## 3. Functional Requirements

### 3.1 Subsystem 1: Edge Sensor Acquisition & Context Awareness (`sensor_node` — Gan)
* **FR-SEN-01 `[MUST]` (Periodic Multi-Sensor Simulation):** `sensor_node` shall spawn three independent periodic POSIX threads simulating:
  1. $\text{CO}_2$ concentration ($400\text{–}2500\text{ ppm}$), $T = 50\text{ ms}$.
  2. $\text{PM}_{2.5}$ particulate concentration ($5\text{–}150\text{ }\mu\text{g/m}^3$), $T = 50\text{ ms}$.
  3. Ambient Temperature ($18\text{–}38^\circ\text{C}$) and Relative Humidity ($30\text{–}85\%$), $T = 100\text{ ms}$.
* **FR-SEN-02 `[MUST]` (Drift-Free Interval Timers):** All periodic sensor threads shall use `timer_create(CLOCK_MONOTONIC, ...)` with `timer_settime()` delivering pulses/signals rather than relative `usleep()` loops.
* **FR-SEN-03 `[MUST]` (Noise & Synthetic Spike Profiles):** The simulator shall support configurable noise injection and deterministic threshold-crossing spike profiles ($\text{CO}_2 > 1000\text{ ppm}$, $\text{PM}_{2.5} > 35\text{ }\mu\text{g/m}^3$, and Humidity $> 70\%$) callable from the fault harness.
* **FR-SEN-04 `[MUST]` (Signal Filtering & Filter-Lag Separation):** Each sensor thread shall apply a configurable $N$-sample moving-average filter (default $N = 5$). Because a 5-sample filter at $T = 50\text{ ms}$ introduces $\sim 100\text{–}250\text{ ms}$ of step-response lag before threshold crossing, **sensing/filter lag** shall be tracked and reported separately from **hard real-time detection-to-actuation latency ($R_1$)**.
* **FR-SEN-05 `[MUST]` (Bounded Ring Buffer, Producer CRC & Overflow Policy):** Filtered readings, monotonic timestamps, monotonic sequence numbers, and status flags shall be written into a bounded ring buffer (capacity $\ge 32$ slots):
  * **Producer-Side Integrity:** The writing sensor thread shall zero-initialize (`memset`) the record, populate all fields, and compute and store `crc32` **inside the ring buffer slot** before advancing the write index.
  * **Overflow Policy:** If the ring buffer is full, new writes shall **overwrite the oldest unread entry** and increment `rb_overflow_count` so safety actuation always accesses the freshest environmental state.
* **FR-SEN-06 `[MUST]` (Edge-Triggered Anomaly Alerting):** Upon a threshold-crossing transition (`NORMAL -> ALERT`) where filtered $\text{CO}_2 > 1000\text{ ppm}$ or $\text{PM}_{2.5} > 35\text{ }\mu\text{g/m}^3$, the sensor thread shall capture `trigger_cycles = ClockCycles()` and `trigger_ns = clock_gettime(CLOCK_MONOTONIC)` and immediately wake `actuator_ctrl_thr` via `pthread_cond_signal()`. While remaining in `ALERT`, periodic status refreshes shall occur at most every $500\text{ ms}$ rather than every $50\text{ ms}$ sample.

### 3.2 Subsystem 2: Hard Real-Time Actuator Control & Watchdog Safety (`actuator_ctrl` & `watchdog` — Tan)
* **FR-ACT-01 `[MUST]` (Deterministic HVAC & Alarm Actuation):** Upon waking from an anomaly signal, `actuator_ctrl_thr` shall acquire the shared state lock, read the latest IAQ state, engage the simulated HVAC exhaust fan, and assert the emergency alarm.
  * `[MUST]` Binary/emergency actuation (`OFF` vs. `EMERGENCY_MAX` + alarm `ON`).
  * `[COULD]` Severity-scaled fan duty cycle (`LOW` / `MEDIUM` / `MAX`) based on pollutant magnitude.
* **FR-ACT-02 `[SHOULD]` (Context-Aware Comfort Rule & Hysteresis):**
  * When $\text{CO}_2 \le 1000\text{ ppm}$ and $\text{PM}_{2.5} \le 35\text{ }\mu\text{g/m}^3$, if Relative Humidity $> 70\%$ or Temperature $> 30^\circ\text{C}$, `actuator_ctrl_thr` shall engage HVAC fan `LOW` (comfort mode) with emergency alarm `OFF`.
  * To prevent chattering, emergency alarm deactivation shall require hysteresis ($\text{CO}_2 < 900\text{ ppm}$ and $\text{PM}_{2.5} < 30\text{ }\mu\text{g/m}^3$ for $\ge 3$ consecutive samples).
* **FR-ACT-03 `[MUST]` (Dual-Clock Timing Instrumentation):** `actuator_ctrl_thr` shall record timestamps at anomaly detection ($t_0$), wake-up ($t_1$), and actuation completion ($t_2$) using `ClockCycles()` (converted via `SYSPAGE_ENTRY(qtime)->cycles_per_sec`) **and** cross-check intervals against `clock_gettime(CLOCK_MONOTONIC)` to detect any VirtualBox TSC drift. Computed WCET ($C_1 = t_2 - t_1$), WCRT ($R_1 = t_2 - t_0$), and pass/fail status ($R_1 \le 10\text{ ms}$) shall be logged.
* **FR-ACT-04 `[MUST]` (Priority Inheritance Toggle & QNX Default Safeguard):** Because QNX Neutrino enables Priority Inheritance on `pthread_mutex_t` by default, the Baseline vs. Resolution synchronization wrapper shall:
  1. Explicitly call `pthread_mutexattr_setprotocol(&attr, PTHREAD_PRIO_NONE)` in Baseline mode and check the return code (`EOK` vs. `ENOTSUP`/`EINVAL`).
  2. **Early Target Verification:** Validate on `vm1` that `PTHREAD_PRIO_NONE` disables PI as expected.
  3. **Fallback Mechanism:** If QNX SDP 8.0 enforces PI even under `PTHREAD_PRIO_NONE`, Baseline mode shall protect the shared buffer with a POSIX unnamed binary semaphore (`sem_t` via `sem_init(&sem, 0, 1)`, which does not perform priority inheritance), while QNX Resolution mode uses `pthread_mutex_t` with `PTHREAD_PRIO_INHERIT`.
* **FR-ACT-05 `[SHOULD]` (Watchdog Liveness & Timed-Wait Heartbeat):** `watchdog_thr` ($T = 200\text{ ms}$, $P = 22$) shall monitor heartbeat counters from all sensor threads and `actuator_ctrl_thr`. To prevent false timeouts during idle periods, `actuator_ctrl_thr` shall wait using `pthread_cond_timedwait()` configured with `CLOCK_MONOTONIC` (`pthread_condattr_setclock`) and a timeout $\le 100\text{ ms}$, incrementing its heartbeat on every wakeup or timeout. If any monitored thread misses 2 consecutive watchdog intervals ($400\text{ ms}$), `watchdog_thr` shall log `WATCHDOG_TIMEOUT` and force HVAC fan to **fail-safe ON**.
* **FR-ACT-06 `[MUST]` (Autonomous Safety Path Independence):** Local safety actuation (`actuator_ctrl_thr` + `watchdog_thr`) inside `sensor_node` shall never block waiting on `ipc_security_broker` or `telemetry_client`. If Process 2 or Process 3 crashes or is unreachable, `sensor_node` shall continue local sensing, filtering, and hard real-time ventilation actuation uninterrupted.

### 3.3 Subsystem 3: QNX IPC & Security Gateway (`ipc_security_broker` — Alfred)
* **FR-IPC-01 `[MUST]` (Named Channel Registration):** `ipc_security_broker` shall register `"iaq_security_broker"` via `name_attach(NULL, "iaq_security_broker", 0)`.
* **FR-IPC-02 `[MUST]` (Synchronous Dispatch & Disconnect Handling):** The broker's `MsgReceive()` loop shall handle:
  * Pulses (`rcvid == 0`): `_PULSE_CODE_DISCONNECT` (calling `ConnectDetach(msg.pulse.scoid)` and clearing stale subscriber registrations), `_PULSE_CODE_UNBLOCK`, and sensor anomaly pulses.
  * Messages (`rcvid > 0`): `MSG_IAQ_SUBMIT`, `MSG_IAQ_FETCH`, `MSG_SUBSCRIBE_EVENT`, and `MSG_SET_MODE`, replying synchronously via `MsgReply()`.
* **FR-IPC-03 `[MUST]` (Integrity, Simulated Auth & Replay Validation):** On every `MSG_IAQ_SUBMIT` packet, `ipc_security_broker` shall validate in order:
  1. **Simulated Authentication Token:** Verify `pkt.auth_token == IAQ_AUTH_TOKEN` *(explicitly scoped as a lightweight simulated access token, not cryptographic authentication)*. Reject mismatches with `STATUS_ERR_AUTH` and increment `auth_fail_count`.
  2. **CRC-32 Integrity Check:** Recompute CRC-32 over the payload bytes preceding `pkt.crc32` and compare against `pkt.crc32` (originally computed by the sensor producer). Reject torn/corrupted packets with `STATUS_ERR_CRC` and increment `crc_fail_count`.
  3. **Monotonic Sequence Replay Check (`[SHOULD]`):** Verify `pkt.seq_num > last_valid_seq`. Reject duplicate or out-of-order replayed packets with `STATUS_ERR_REPLAY` and increment `replay_fail_count`.
* **FR-IPC-04 `[MUST]` (Event-Driven Subscriber Notification):** When a validated anomaly packet is accepted, `ipc_security_broker` shall notify registered subscribers asynchronously via `MsgDeliverEvent()` (delivering a `SIGEV_PULSE`).

### 3.4 Subsystem 4: Telemetry Offloader, UDP Streaming & Fault-Injection Harness (`telemetry_client` — Lee)
* **FR-TEL-01 `[MUST]` (Event-Driven Pull with Startup Retry):** `telemetry_client` ($P = 8$, lowest priority) shall connect to `ipc_security_broker` via `name_open("iaq_security_broker", 0)` using a retry loop (e.g., $200\text{ ms}$ backoff, up to 10 retries) to tolerate startup ordering. After registering its `sigevent` (`MSG_SUBSCRIBE_EVENT`), it shall block waiting for either a broker `SIGEV_PULSE` wakeup (immediate pull on anomaly) or a $250\text{ ms}$ periodic fallback timer, then pull validated telemetry via `MsgSend(MSG_IAQ_FETCH)`.
* **FR-TEL-02 `[SHOULD]` (JSON Serialization & UDP Offloading):** Validated IAQ records and health counters (`valid_count`, `crc_fail_count`, `auth_fail_count`, `replay_fail_count`, `wcrt_us`, `deadline_misses`) shall be serialized as UTF-8 JSON and sent over BSD UDP sockets (`AF_INET`, `SOCK_DGRAM`) to the Windows 11 Host-Only IP (`192.168.56.1:<port>`).
* **FR-TEL-03 `[SHOULD]` (Host Dashboard & Optional GenAI Offloader):**
  * `[SHOULD]` A lightweight Python UDP listener (`host/udp_dashboard.py`) shall display real-time IAQ values, actuation latency, and error counters on the host.
  * `[COULD]` An asynchronous host-side GenAI summary module may analyze logged IAQ trends offline/off-path without affecting QNX real-time execution.
* **FR-TEL-04 `[MUST]` (Deterministic Fault-Injection CLI):** Provide a CLI menu / command interface enabling live toggling and reproducible demo execution:
  1. Switch mode: `BASELINE (Faulty)` vs. `QNX_RESOLUTION (Fixed)`.
  2. Run **Scenario 1 (Priority Inversion)** scripted sequence (single-shot or 50-cycle batch).
  3. Run **Scenario 2 (Race Condition / Torn Read)** high-frequency contention batch ($\ge 200$ packets).
  4. Trigger **Watchdog Stall** (suspend a sensor thread for $600\text{ ms}$).
  5. Trigger **Simulated Auth / Replay Fault** (send invalid token or duplicate `seq_num`).
  6. Export timing & error summary CSV for report plots.

---

## 4. Real-Time Timing, Scheduling & Schedulability Analysis

### 4.1 Task Model & Real-Time Parameters ($T_i, C_i, D_i, P_i$)
All application threads shall use `PTHREAD_EXPLICIT_SCHED` under `SCHED_FIFO` and pin to **CPU Core 0** via `ThreadCtl(_NTO_TCTL_RUNMASK, ...)` during verification so preemption and priority inheritance are deterministic on VirtualBox.

| Task | Process | Thread Name | Owner | Type | Policy | Priority ($P_i$) | Period ($T_i$) | Normal WCET ($C_i$) | Deadline ($D_i$) | $U_i = C_i / T_i$ | Criticality |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| $\tau_1$ | `sensor_node` | `actuator_ctrl_thr` | Tan | Sporadic | `SCHED_FIFO` | **24** | $\ge 50\text{ ms}$ | $\le 1.5\text{ ms}$ | **$\le 10\text{ ms}$** | $0.030$ | **Hard RT** |
| $\tau_2$ | `sensor_node` | `watchdog_thr` | Tan | Periodic | `SCHED_FIFO` | **22** | $200\text{ ms}$ | $\le 1.0\text{ ms}$ | $20\text{ ms}$ | $0.005$ | **Hard RT** |
| $\tau_3$ | `ipc_security_broker` | `broker_main_thr` | Alfred | Event | `SCHED_FIFO` | **20*** | $\ge 50\text{ ms}$ | $\le 2.0\text{ ms}$ | $25\text{ ms}$ | $0.040$ | **Firm RT** |
| $\tau_4$ | `sensor_node` | `co2_sensor_thr` | Gan | Periodic | `SCHED_FIFO` | **16** | $50\text{ ms}$ | $\le 3.0\text{ ms}$† | $50\text{ ms}$ | $0.060$ | **Firm RT** |
| $\tau_5$ | `sensor_node` | `pm25_sensor_thr` | Gan | Periodic | `SCHED_FIFO` | **15** | $50\text{ ms}$ | $\le 3.0\text{ ms}$ | $50\text{ ms}$ | $0.060$ | **Firm RT** |
| $\tau_6$ | `sensor_node` | `temp_hum_sensor_thr` | Gan | Periodic | `SCHED_FIFO` | **14** | $100\text{ ms}$ | $\le 2.0\text{ ms}$ | $100\text{ ms}$ | $0.020$ | **Soft RT** |
| $\tau_7$ | `sensor_node` | `local_drain_thr` | Lee | Periodic | `SCHED_FIFO` | **10** | $100\text{ ms}$ | $\le 4.0\text{ ms}$‡ | $100\text{ ms}$ | $0.040$ | **Soft RT** |
| $\tau_8$ | `telemetry_client` | `udp_offload_thr` | Lee | Periodic | `SCHED_FIFO` | **8** | $250\text{ ms}$ | $\le 5.0\text{ ms}$ | $250\text{ ms}$ | $0.020$ | **Best-Effort** |

*Notes:*
* **\*QNX IPC Priority Float ($\tau_3$):** Channels created via `name_attach()` automatically inherit the calling client's priority during `MsgReceive()`–`MsgReply()`. Thus $\tau_3$ runs at base priority $20$ when idle and floats to the sender's priority ($10$–$16$ for telemetry, $8$ for client fetches), preventing priority inversion across IPC. This behavior shall be documented in the Technical Report.
* **†Fault-Injection Mode ($\tau_4$):** Under normal operation, $C_4 \le 3.0\text{ ms}$. Only when Scenario 1 Fault-Injection is explicitly triggered does $\tau_4$ execute a synthetic $15\text{–}25\text{ ms}$ mutex-free CPU burst to expose priority inversion.
* **‡Critical Section Bound ($\tau_7$):** Although $\tau_7$'s total WCET is $\le 4.0\text{ ms}$, its mutex critical section holding the shared buffer lock is bounded to $B_1 \le 2.0\text{ ms}$.

### 4.2 Theoretical Schedulability Analysis (Baseline Reference for Report)
* **Total CPU Utilization:**
  $$U = \sum_{i=1}^{8} \frac{C_i}{T_i} = 0.030 + 0.005 + 0.040 + 0.060 + 0.060 + 0.020 + 0.040 + 0.020 = 0.275 \text{ (27.5\%)}$$
* **Liu & Layland RM Utilization Bound ($n = 8$):**
  $$U_{\text{RM}}(8) = 8\left(2^{1/8} - 1\right) \approx 0.724 \text{ (72.4\%)}$$
  Since $U = 0.275 \ll 0.724$, the nominal task set is comfortably schedulable under fixed-priority preemptive scheduling.
* **Worked Response-Time Analysis (RTA) for Hard Real-Time Actuator $\tau_1$ ($P_1 = 24$, highest priority, $hp(1) = \emptyset$):**
  * **QNX Resolution Mode (`PTHREAD_PRIO_INHERIT`):** Blocking is bounded strictly by $\tau_7$'s critical section ($B_1 \le 2.0\text{ ms}$):
    $$R_1 = C_1 + B_1 = 1.5\text{ ms} + 2.0\text{ ms} = 3.5\text{ ms} \le D_1 = 10.0\text{ ms} \quad (\text{PASS})$$
  * **Baseline Faulty Mode (No PI + $20\text{ ms}$ synthetic $\tau_4$ burst):** $\tau_1$ suffers unbounded priority inversion from $\tau_4$:
    $$R_1 = C_1 + B_1 + C_{4,\text{fault}} = 1.5\text{ ms} + 2.0\text{ ms} + 20.0\text{ ms} = 23.5\text{ ms} > D_1 = 10.0\text{ ms} \quad (\text{DEADLINE MISS})$$

### 4.3 Real-Time Requirements
* **RT-01 `[MUST]` (Hard Actuation Deadline):** In QNX Resolution mode, `actuator_ctrl_thr` ($\tau_1$) shall achieve $R_1 \le 10\text{ ms}$ for **100%** of 50 scripted consecutive anomaly-crossing cycles (spike $\rightarrow$ actuate $\rightarrow$ reset).
* **RT-02 `[MUST]` (Bounded Priority Inversion):** With `PTHREAD_PRIO_INHERIT`, blocking time $B_1$ on $\tau_1$ shall remain $\le 2.0\text{ ms}$ with zero medium-priority preemption interference.
* **RT-03 `[MUST]` (Core 0 Pinning & VM Timing Caveat):** All Scenario 1 threads shall pin to Core 0 via `ThreadCtl(_NTO_TCTL_RUNMASK, ...)`. Timing results collected on VirtualBox shall cross-check `ClockCycles()` against `clock_gettime(CLOCK_MONOTONIC)`, and VirtualBox hypervisor jitter caveats shall be documented in the Technical Report.
* **RT-04 `[MUST]` (Kernel Traceability):** The system shall execute cleanly under `tracelogger` (e.g., `tracelogger -n 1 -s 10 -f baseline.kev` and `resolution.kev`) to capture scheduling transitions, mutex blocks, and priority inheritance boosts for QNX System Profiler analysis.

---

## 5. Interface & Data Structure Requirements

### 5.1 Shared IAQ Telemetry Packet Specification (`include/iaq_protocol.h`)
All fields are ordered from widest to narrowest alignment to eliminate implicit struct padding; producers must zero-initialize packets with `memset(&pkt, 0, sizeof(pkt))` prior to population and CRC-32 calculation.

```c
#include <stdint.h>
#include <stddef.h>

#define IAQ_AUTH_TOKEN 0x514E5838U /* "QNX8" simulated access token */

typedef struct {
    uint64_t timestamp_ns;    /* CLOCK_MONOTONIC timestamp (ns) */
    uint64_t trigger_cycles;  /* ClockCycles() captured at breach detection */
    uint32_t seq_num;         /* Monotonically increasing packet sequence number */
    float    co2_ppm;         /* Filtered CO2 (ppm) */
    float    pm25_ugm3;       /* Filtered PM2.5 (ug/m3) */
    float    temp_c;          /* Filtered Temperature (C) */
    float    humidity_pct;    /* Filtered Humidity (%) */
    uint32_t auth_token;      /* Simulated authentication token */
    uint16_t msg_type;        /* MSG_IAQ_SUBMIT, MSG_IAQ_FETCH, MSG_SUBSCRIBE_EVENT, MSG_SET_MODE */
    uint16_t flags;           /* Bit0: CO2_ALERT, Bit1: PM25_ALERT, Bit2: COMFORT_FAN, Bit3: BASELINE */
    uint32_t crc32;           /* CRC-32 computed by producer over offset 0..offsetof(crc32)-1 */
    uint32_t reserved;        /* Explicit 4-byte tail padding for 8-byte struct alignment */
} iaq_packet_t;

_Static_assert(sizeof(iaq_packet_t) == 48, "iaq_packet_t size/padding mismatch");
_Static_assert(offsetof(iaq_packet_t, crc32) == 40, "crc32 offset mismatch");
```

* **IF-01 `[MUST]` (Single Protocol Header):** `include/iaq_protocol.h` shall define `iaq_packet_t`, `_Static_assert` checks, message types, pulse codes, status codes (`STATUS_OK`, `STATUS_ERR_AUTH`, `STATUS_ERR_CRC`, `STATUS_ERR_REPLAY`), and threshold constants.
* **IF-02 `[SHOULD]` (UDP JSON Schema):** `telemetry_client` shall emit UTF-8 JSON datagrams containing: `seq`, `ts_ns`, `co2`, `pm25`, `temp`, `hum`, `fan_state`, `alarm`, `mode`, `wcrt_us`, `deadline_misses`, `crc_errors`, `auth_errors`, and `replay_errors`.

---

## 6. Concurrency Verification & Test Plan (Baseline vs. QNX Resolution)

### 6.1 Scenario 1: Deterministic Priority Inversion (Gan, Tan, Lee)
To guarantee deterministic overlap rather than relying on chance scheduling, Scenario 1 shall use a scripted trigger sequence on Core 0:
1. Low-priority `local_drain_thr` ($\tau_7$, $P=10$) acquires the shared buffer lock, signals `sem_med_start`, and holds the lock for $\sim 1.5\text{ ms}$ of simulated buffer work.
2. Medium-priority `co2_sensor_thr` ($\tau_4$, $P=16$) wakes on `sem_med_start`, signals an anomaly trigger to `actuator_ctrl_thr` ($\tau_1$, $P=24$), and executes a **mutex-free** CPU-bound busy loop ($20\text{ ms}$) *outside* the critical section.
3. High-priority `actuator_ctrl_thr` ($\tau_1$, $P=24$) wakes and immediately attempts to acquire the shared buffer lock held by $\tau_7$.

* **VER-01 `[MUST]` (Baseline — Faulty Run):** Buffer protected without PI (`PTHREAD_PRIO_NONE` verified on `vm1`, or binary `sem_t` fallback). $\tau_4$ preempts $\tau_7$ for $\sim 20\text{ ms}$, causing $\tau_1$ to miss its $10\text{ ms}$ hard deadline ($R_1 > 10\text{ ms}$).
* **VER-02 `[MUST]` (QNX Resolution Run):** Buffer protected with `PTHREAD_PRIO_INHERIT`. QNX Neutrino boosts $\tau_7$ to $P=24$ when $\tau_1$ blocks, preempting $\tau_4$. $\tau_7$ releases the lock within $\le 2\text{ ms}$, and $\tau_1$ completes actuation within $R_1 \le 10\text{ ms}$ (**0 deadline misses**).

### 6.2 Scenario 2: Single-Variable Race Condition / Torn Read (Gan, Alfred)
To isolate the concurrency defect to a **single variable**, synchronous QNX IPC (`MsgSend` / `MsgReceive` / `MsgReply`) remains active in **both** runs; only the shared ring-buffer mutex is toggled.
* **Producer-Consumer CRC Rule:** Sensor threads compute `crc32` and store it into the ring buffer slot. `local_drain_thr` copies the slot verbatim (including `crc32`, **without recomputing it**) and sends it to `ipc_security_broker`, which verifies `crc32`.

* **VER-03 `[MUST]` (Baseline — Faulty Run):** Ring-buffer mutex disabled (`--mode=baseline`), with deliberate `sched_yield()` injected mid-struct write between updating `seq_num`/`co2_ppm` and writing `crc32`. Torn reads reach `ipc_security_broker` and fail CRC-32 validation (`crc_fail_count > 0`).
* **VER-04 `[MUST]` (QNX Resolution Run):** Ring-buffer mutex enabled (`--mode=resolution`) under identical write frequency and IPC transport. Zero torn reads occur (`crc_fail_count == 0` over $\ge 200$ packets).

### 6.3 Formal Test Case Matrix
| Test ID | Scenario / Target | Command / Trigger | Pass Criterion | Evidence Artifact |
| :--- | :--- | :--- | :--- | :--- |
| **TC-01** | PI Baseline (Faulty) | `./sensor_node --mode=baseline --test=pi` | $\tau_1$ misses deadline ($R_1 > 10\text{ ms}$) in $\ge 90\%$ of trials | `logs/tc01_pi_baseline.csv`, `traces/pi_baseline.kev` |
| **TC-02** | PI QNX Resolution | `./sensor_node --mode=resolution --test=pi --cycles=50` | $R_1 \le 10\text{ ms}$ for **50/50** cycles; `P=10->24->10` visible in trace | `logs/tc02_pi_resolution.csv`, `traces/pi_resolution.kev` |
| **TC-03** | Race Condition Baseline | `./sensor_node --mode=baseline --test=race --count=200` | `ipc_security_broker` logs `crc_fail_count > 0` (torn reads detected) | `logs/tc03_race_baseline.log` |
| **TC-04** | Race Condition Resolution | `./sensor_node --mode=resolution --test=race --count=200` | `crc_fail_count == 0` across all 200 packets (100% valid) | `logs/tc04_race_resolution.log` |
| **TC-05** | Security Auth & Replay | CLI menu: inject bad `auth_token` + duplicate `seq_num` | Broker replies `STATUS_ERR_AUTH` & `STATUS_ERR_REPLAY`; counters increment | `logs/tc05_security.log` |
| **TC-06** | Watchdog Stall & Fail-Safe | CLI menu: stall `co2_sensor_thr` for $600\text{ ms}$ | `watchdog_thr` logs `WATCHDOG_TIMEOUT` within $\le 450\text{ ms}$; HVAC forced ON | `logs/tc06_watchdog.log` |
| **TC-07** | Broker Crash Autonomy | `slay ipc_security_broker` during active spike | `sensor_node` continues local actuation ($R_1 \le 10\text{ ms}$); no hang/crash | `logs/tc07_autonomy.log` |
| **TC-08** | Client Disconnect & UDP | Kill `telemetry_client` (`SIGINT`), then restart | Broker handles `_PULSE_CODE_DISCONNECT`; host dashboard receives JSON on restart | `logs/tc08_disconnect_udp.log` |

---

## 7. Non-Functional & Platform Requirements

* **NFR-01 `[MUST]` (Target Compilation & Execution):** All target C/C++ binaries shall compile cleanly with zero errors using QNX SDP 8.0 `qcc -Vgcc_ntox86_64` via `Makefile` (`make all`, `make clean`) and execute on `vm1` (QNX Neutrino 8.0.0, Oracle VirtualBox).
* **NFR-02 `[MUST]` (Deployment & Startup Order):** Binaries shall deploy via VS Code QNX Toolkit / Momentics IDE over `qconn` (TCP port `8000`, `192.168.56.x`). Recommended launch order: `ipc_security_broker` $\rightarrow$ `sensor_node` $\rightarrow$ `telemetry_client` (with `name_open()` retry backoff).
* **NFR-03 `[MUST]` (Graceful Shutdown):** All three processes shall catch `SIGINT`/`SIGTERM` to delete timers, destroy mutexes/condvars, call `name_detach()`, close sockets, and flush CSV logs cleanly.
* **NFR-04 `[MUST]` (Non-Perturbing Logging):** Console prints and file I/O shall be deferred outside critical sections and never execute inside `actuator_ctrl_thr`'s measured $t_0 \rightarrow t_2$ window.
* **NFR-05 `[MUST]` (Git Commit Balance):** All 4 members shall commit regularly to their assigned modules so `git shortlog -sn` reflects balanced technical contributions.

---

## 8. Requirements Traceability Matrix (RTM)

| Req ID | Priority | Summary | Owner | QNX Primitive / Mechanism | Test Case(s) | Rubric Link |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `FR-SEN-01..06` | MUST | Periodic sensors, filter, ring buffer, producer CRC, edge alert | Gan | `timer_create(CLOCK_MONOTONIC)`, `pthread_mutex_t`, `pthread_cond_signal()` | `TC-01..04` | Code (3%), Report (10%) |
| `FR-ACT-01..06` | MUST/SHOULD | Actuation, comfort/hysteresis, dual-clock log, PI toggle, watchdog, autonomy | Tan | `SCHED_FIFO`, `pthread_cond_timedwait()`, `PTHREAD_PRIO_INHERIT`, `ClockCycles()` | `TC-01..02`, `TC-06..07` | Code (3%), Demo (3%), Report (10%) |
| `FR-IPC-01..04` | MUST | Named IPC broker, auth/CRC/replay validation, event push, disconnect | Alfred | `name_attach()`, `MsgReceive()`, `MsgReply()`, `MsgDeliverEvent()`, `_PULSE_CODE_DISCONNECT` | `TC-03..05`, `TC-08` | Code (3%), Report (10%) |
| `FR-TEL-01..04` | MUST/SHOULD | Event-driven pull client, UDP JSON offload, fault-injection CLI | Lee | `name_open()`, `MsgSend()`, BSD UDP sockets | `TC-01..08` | Code (3%), Demo (3%), Report (10%) |
| `RT-01..04` | MUST | $D_1 \le 10\text{ ms}$, PI bound, Core 0 pin, `.kev` tracing | Tan, All | `ThreadCtl(_NTO_TCTL_RUNMASK)`, `tracelogger`, System Profiler | `TC-01..02` | Report (10%), Demo (3%) |
| `IF-01..02` | MUST/SHOULD | 48-byte `iaq_packet_t` with `_Static_assert`, UDP JSON schema | All | `include/iaq_protocol.h` | `TC-03..05`, `TC-08` | Code (3%), Report (10%) |
| `VER-01..04` | MUST | Scenario 1 (PI) & Scenario 2 (Race) Baseline vs. Resolution | All | `PTHREAD_PRIO_NONE`/`sem_t` vs. `PTHREAD_PRIO_INHERIT`; mutex toggle | `TC-01..04` | Demo (3%), Code (3%), Report (10%) |
| `NFR-01..05` | MUST | QNX 8.0 build, `qconn`, clean shutdown, deferred logs, Git balance | All | `qcc`, `Makefile`, `SIGINT` handler, Git | Build + `git shortlog` | Code (3%) |

---

## Appendix A: Course Deliverables & Rubric Compliance (Total: 20%)

*Effective Submission Target:* **Sunday, 13 December 2026, 23:59** *(Portal closes Monday, 14 December 2026, 12:00 AM)*.

| Deliverable | Weight | Format / Length | Mandatory Content Checklist |
| :--- | :--- | :--- | :--- |
| **Technical Report** (`DEL-RPT`) | **10%** | PDF, ~15–20 pages (excl. appendices) | • Published UbiComp IAQ/HVAC adaptation & full $(T_i, C_i, D_i, P_i)$ timing table + RTA math<br>• Peer-reviewed papers CP synthesis (IEEE / ACM / ScienceDirect)<br>• **3-RTOS Evaluation Matrix** (e.g., QNX Neutrino 8.0 vs. FreeRTOS vs. Zephyr / RT-Linux)<br>• QNX SIL architecture, VirtualBox timing caveats, filter-lag vs. $R_1$ analysis, Baseline vs. Resolution tables & System Profiler screenshots |
| **QNX SIL Implementation Code** (`DEL-COD`) | **3%** | ZIP archive + text files | • Full compilable C/C++ source for all 3 processes + `include/iaq_protocol.h` + `host/udp_dashboard.py`<br>• Working `Makefile` targeting `x86_64`<br>• Captured QNX System Profiler trace files (`.kev`) for Baseline and Resolution runs<br>• Exported Git commit balance log (`git shortlog -sn`, `git log --stat`) across all 4 members |
| **Presentation & SIL Demo Video** (`DEL-VID`) | **3%** | 6–8 min video posted to group discussion | • All 4 members present, narrating, with **faces visible**<br>• Live QNX Virtual Target (`vm1`) demo contrasting Baseline vs. QNX Resolution runs (`TC-01..TC-04`) and timing verification |
| **Forum Q&A** (`DEL-FRM`) | **2%** | E-learning discussion forum posts | • Each student posts $\ge 1$ meaningful technical question on another group's work<br>• Each student posts $\ge 1$ thoughtful technical response |
| **Group Reflection** (`DEL-REF`) | **2%** | 500–1000 words | • Structured using **Gibbs' Reflective Cycle**<br>• What was learned, challenges faced, evolution of understanding<br>• Individual technical & collaborative reflections from all 4 members + concluding group-level synthesis |
