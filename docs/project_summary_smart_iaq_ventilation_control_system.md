# Project Summary: IoT-Based Smart Indoor Air Quality (IAQ) & Ventilation Control System (QNX SIL)

## 1. Project Overview
This project implements a Software-in-the-Loop (SIL) real-time embedded system on **QNX Neutrino RTOS (SDP 8.0)** simulating an **IoT-Based Smart Indoor Air Quality (IAQ) & Ventilation Control System**. The system monitors simulated environmental metrics ($\text{CO}_2$, $\text{PM}_{2.5}$, Temperature, and Humidity) and triggers deterministic, hard real-time HVAC exhaust and alarm actuation when air quality breaches safety thresholds.

* **Target UN SDG Alignment:** SDG 11 (Sustainable Cities and Communities) & SDG 3 (Good Health and Well-being)
* **Target Platform:** QNX Neutrino 8.0 (`x86_64` VirtualBox VM via QNX Momentics IDE / VS Code QNX Toolkit)
* **Key Real-Time Thresholds:**
  * $\text{CO}_2 > 1000\text{ ppm}$
  * $\text{PM}_{2.5} > 35\text{ }\mu\text{g/m}^3$

---

## 2. Team & Module Allocation

| Member | Assigned Role | QNX Subsystem & Module Logic | Real-Time Parameters & QNX Primitives |
| :--- | :--- | :--- | :--- |
| **Gan** (Member 1) | **Edge Sensor & Context-Awareness Lead** | **Process 1 (`sensor_node`):** Simulates 3 periodic sensor threads ($\text{CO}_2$, $\text{PM}_{2.5}$, Temp/Humidity) with injected noise/faults and a moving-average filter. Writes readings to a shared ring buffer and fires an anomaly pulse when thresholds are breached. | **Period ($T_i$):** $50\text{ ms} - 100\text{ ms}$<br>**Primitives:** `timer_create(CLOCK_MONOTONIC)`, ring buffer + `pthread_mutex_t`, `MsgSendPulse()` |
| **Tan** (Member 2) | **Hard Real-Time Actuator & Safety Lead** | **Process 1 (`actuator_ctrl` + `watchdog` threads):** Waits for anomaly signals or shared state updates to engage the simulated HVAC exhaust fan and emergency alarm, while continuously monitoring thread liveness. | **Priority ($P_i$):** Highest (`SCHED_FIFO`)<br>**Deadline ($D_i$):** $\le 10\text{ ms}$ response<br>**Primitives:** `pthread_cond_wait()`, `PTHREAD_PRIO_INHERIT`, `ClockCycles()` for WCET ($C_i$) logging |
| **Alfred** (Member 3) | **QNX IPC & Security Gateway Lead** | **Process 2 (`ipc_security_broker`):** Serves as the central IPC server validating a CRC/checksum and authentication token on incoming sensor packets before routing approved telemetry or triggering asynchronous events. | **Primitives:** `name_attach()`, `MsgReceive()`, `MsgReply()`, `MsgDeliverEvent()`, `_PULSE_CODE_DISCONNECT` handling |
| **Lee** (Member 4) | **Analytics, GenAI Offloader & Fault-Injection Lead** | **Process 3 (`telemetry_client` + Fault Harness):** Pulls validated IAQ logs from Process 2, streams JSON packets over UDP to a host dashboard/GenAI script, and provides a CLI menu to inject CPU starvation or mutex deadlocks for verification. | **Priority ($P_i$):** Lowest<br>**Primitives:** `name_open()`, `MsgSend()`, BSD sockets (Host-Only IP), fault-injection triggers |

---

## 3. Concurrency & Real-Time Verification Plan

### Scenario 1: Priority Inversion (Gan, Tan, and Lee)
* **Baseline (Faulty) Run:** Lee's low-priority analytics thread locks the shared telemetry buffer mutex and is preempted by Gan's medium-priority sensor filtering thread. This blocks Tan's high-priority emergency ventilation actuator, causing it to miss its hard deadline ($D_i$).
* **QNX Resolution Run:** Enable `PTHREAD_PRIO_INHERIT` on the shared mutex. Lee's thread temporarily inherits Tan's high priority, releases the lock immediately, and allows the actuator to meet its deadline.

### Scenario 2: Race Condition / Corrupted Sensor State (Gan and Alfred)
* **Baseline (Faulty) Run:** Multiple sensor threads update the shared IAQ data structure concurrently while IPC packets are read without synchronization, causing torn reads (e.g., mismatched timestamps and $\text{CO}_2$ spikes) that fail Alfred's checksum validation.
* **QNX Resolution Run:** Enforce mutex-protected ring buffer access paired with synchronous `MsgSend()` / `MsgReceive()` / `MsgReply()` message passing.

---

## 4. Literature Reference Archetype (Phase 1)
* **Recommended Search Keywords (IEEE Xplore / ACM / ScienceDirect):** `"IoT" "Indoor Air Quality" "Real-Time" "Ventilation Control" "Edge"`
* **Example Reference Direction:** Peer-reviewed studies on Edge-based IoT Indoor Air Quality monitoring and automated HVAC actuation systems.