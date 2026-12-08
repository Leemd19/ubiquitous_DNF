# AGENTS.md — QNX Smart IAQ & Ventilation Control System (SIL)

Instructions for AI coding agents working on the **QNX Neutrino RTOS 8.0 (`x86_64`)** Smart IAQ & Ventilation Control System. Read this file before editing code or documentation.

## Project Overview

- **System:** Software-in-the-Loop (SIL) multi-process, multi-threaded real-time embedded system monitoring simulated $\text{CO}_2$, $\text{PM}_{2.5}$, Temperature, and Humidity with hard real-time HVAC exhaust & alarm actuation ($R_1 \le 10\text{ ms}$).
- **Team & Schedule:** 4 developers (**Gan, Tan, Alfred, Lee**) working in parallel with rubric-graded Git commit balance. Effective submission deadline: **Sunday, 13 December 2026, 23:59**.
- **Stack:** C (`qcc -Vgcc_ntox86_64`, POSIX threads/timers, QNX native IPC) running on QNX Neutrino 8.0.0 (`vm1` in Oracle VirtualBox) + Python 3 UDP dashboard on the Windows 11 host (`192.168.56.1`).

## Context Pointers

Read the authoritative doc before acting on its branch; if code and docs disagree, report the discrepancy and ask which is current:

- **Requirements, timing model ($T_i, C_i, D_i, P_i$), RTA math, `iaq_packet_t`, test cases (`TC-01`..`TC-08`), and rubric deliverables** → [`REQUIREMENTS.md`](REQUIREMENTS.md)
- **QNX SDP 8.0 toolchain, VirtualBox `vm1`, `qconn` (TCP 8000), and VS Code QNX Toolkit setup/troubleshooting** → [`docs/qnx_tech_stack_environment_setup.md`](docs/qnx_tech_stack_environment_setup.md)
- **High-level project scope and SDG alignment** → [`docs/project_summary_smart_iaq_ventilation_control_system.md`](docs/project_summary_smart_iaq_ventilation_control_system.md)

## Planned Repository Structure & Ownership

Target layout for the C/C++ prototype (follow these paths when creating new files; do not invent alternative top-level folders without team agreement):

```text
ubiquitous_DNF/
├── AGENTS.md                        # Repo-wide invariants (this file)
├── REQUIREMENTS.md                  # Authoritative SRS, timing model, TC-01..TC-08, rubric
├── Makefile                         # Cross-compile targets (qcc -Vgcc_ntox86_64) [Shared]
├── include/
│   └── iaq_protocol.h               # Single protocol contract (iaq_packet_t, enums, thresholds) [Shared]
├── src/
│   ├── sensor_node/                 # Process 1 (sensor_node)
│   │   ├── main.c                   # Process entry, CLI flags, thread startup & SIGINT teardown [Shared]
│   │   ├── sensors.c                # Periodic CO2, PM2.5, Temp/Hum threads + noise/spikes [Gan]
│   │   ├── filter.c                 # N-sample moving-average filter [Gan]
│   │   ├── ring_buffer.c            # Bounded ring buffer, producer CRC-32, overwrite-oldest [Gan]
│   │   ├── actuator.c               # actuator_ctrl_thr, hysteresis, dual-clock timing logger [Tan]
│   │   ├── watchdog.c               # watchdog_thr liveness monitor & fail-safe ON [Tan]
│   │   └── local_drain.c            # Low-prio local_drain_thr (Option A PI contention) [Lee]
│   ├── broker/                      # Process 2 (ipc_security_broker)
│   │   └── ipc_security_broker.c    # name_attach, auth/CRC/replay checks, MsgDeliverEvent [Alfred]
│   └── client/                      # Process 3 (telemetry_client)
│       └── telemetry_client.c       # Event-driven pull, UDP JSON offload, fault-injection CLI [Lee]
├── host/
│   └── udp_dashboard.py             # Windows 11 Host-Only UDP listener & optional GenAI summary [Lee]
├── logs/                            # Captured CSV timing logs & broker verification logs
├── traces/                          # QNX System Profiler .kev kernel traces (Baseline vs. Resolution)
└── docs/                            # Project brief & QNX environment setup guide
```

## Avoiding Conflicts in Parallel Development

Because 4 members commit in parallel for Git commit balance, confine edits to the active member's files and make **minimal, additive edits** (never reformat or reorder unrelated lines) in shared hot-spot files:

- `include/iaq_protocol.h` (packet struct, message/status codes, thresholds)
- `Makefile` (build targets and compiler flags)
- `src/sensor_node/main.c` (thread creation, shared context wiring, shutdown hooks)
- `REQUIREMENTS.md` (requirements, timing parameters, test cases)

## Build, Deploy & Execution Commands

- **Host shell:** Windows PowerShell 5.1 (`;` instead of `&&`); **Target shell (`vm1`):** QNX `ksh` (`root`).
- **Cross-compile (host):** `make all` / `make clean` (via QNX SDP 8.0 `qcc -Vgcc_ntox86_64`) or VS Code **QNX Commands → Build Active Project**.
- **Deploy to `vm1`:** VS Code **Run as QNX Application...** over `qconn` (TCP port `8000`, Host-Only IP `192.168.56.x`).
- **Recommended target launch order on `vm1`:**
  1. `./ipc_security_broker`
  2. `./sensor_node --mode=resolution` *(or `--mode=baseline --test=pi|race`)*
  3. `./telemetry_client`
- **Kernel trace capture on `vm1`:** `tracelogger -n 1 -s 10 -f traces/<name>.kev`
- **Host UDP dashboard (Windows):** `python host/udp_dashboard.py`

## QNX Real-Time, Concurrency & IPC Invariants

- **Priority Inheritance (PI) baseline safeguard:** QNX `pthread_mutex_t` enables PI by default. In Baseline mode, set `PTHREAD_PRIO_NONE` via `pthread_mutexattr_setprotocol()` and verify its return code on `vm1`; if SDP 8.0 ignores or rejects it, protect the shared buffer with an unnamed binary `sem_t` (`sem_init(..., 0, 1)`) for Baseline and `PTHREAD_PRIO_INHERIT` for Resolution.
- **Deterministic Scenario 1 (PI):** Pin participating threads to Core 0 (`ThreadCtl(_NTO_TCTL_RUNMASK, ...)`), synchronize overlap with `sem_med_start`, and run the medium-priority $20\text{ ms}$ fault burst *outside* the shared lock so $\tau_4$ preempts $\tau_7$ instead of blocking on the lock.
- **Autonomous safety path:** Keep `sensor_node` local sensing, filtering, and hard actuation ($R_1 \le 10\text{ ms}$) independent of `ipc_security_broker` and `telemetry_client`; local safety threads must never block on downstream processes.
- **Watchdog-safe wait:** Block `actuator_ctrl_thr` with `pthread_cond_timedwait()` (`CLOCK_MONOTONIC`, timeout $\le 100\text{ ms}$) so its heartbeat updates while idle.
- **Drift-free periodicity:** Drive periodic threads with `timer_create(CLOCK_MONOTONIC, ...)` and `timer_settime()` rather than `usleep()`/`nanosleep()`.
- **Dual-clock timing & deferred I/O:** Measure detection-to-actuation latency ($R_1$) with `ClockCycles()` cross-checked against `clock_gettime(CLOCK_MONOTONIC)` on Core 0. Defer all `printf` and file I/O outside critical sections and measured $t_0 \rightarrow t_2$ windows.
- **Single protocol contract & producer CRC:** Keep `iaq_packet_t`, `_Static_assert` layout guards, and constants exclusively in `include/iaq_protocol.h`. Zero-initialize every packet with `memset(&pkt, 0, sizeof(pkt))`. Sensor threads compute and store `crc32` in the ring-buffer slot; `local_drain_thr` copies the slot verbatim without recomputing `crc32`; `ipc_security_broker` validates simulated `auth_token`, `crc32`, and monotonic `seq_num` (replay check).
- **Single-variable Scenario 2 (Race Condition):** Keep synchronous `MsgSend()` / `MsgReceive()` / `MsgReply()` active in both Baseline and Resolution runs; toggle only the ring-buffer mutex.
- **IPC priority float & cleanup:** Expect `name_attach()` broker threads to inherit caller priority during `MsgReceive()`–`MsgReply()`. Handle `_PULSE_CODE_DISCONNECT` with `ConnectDetach()`, use `name_open()` retry backoff on startup, and release timers, mutexes, channels, and sockets on `SIGINT`/`SIGTERM`.

## Verification & Testing Strategy

- **Real target evidence only:** Validate against `TC-01`..`TC-08` in [`REQUIREMENTS.md`](REQUIREMENTS.md) on `vm1`. Never fabricate timing CSVs, `.kev` traces, or pass results; if `qcc` or `vm1` is unavailable in the current session, state explicitly what was and was not executed.
- **Dual-mode preservation:** Every concurrency change must preserve both **Baseline** (reproducible deadline miss in `TC-01` / CRC torn-read failures in `TC-03`) and **QNX Resolution** (50/50 $R_1 \le 10\text{ ms}$ in `TC-02` / 0 CRC errors in `TC-04`).

## Agent Guardrails

- **Coordinate shared changes:** Ask before changing `iaq_packet_t` layout, thread priorities/deadlines, or switching from Option A (`local_drain.c`) to Option B (`shm_open` cross-process PI).
- **Stay in scope:** Implement only the active task/module; note adjacent issues in your summary rather than refactoring another member's files.
- **Repo hygiene:** Avoid destructive Git commands (`reset --hard`, `push --force`), never commit compiled binaries or `.env`/API keys (for optional host GenAI scripts), and never fabricate commit history.

## Before You Finish (Checklist)

1. Changes are scoped to the assigned member's modules; shared hot-spot file diffs are minimal and additive.
2. Target binaries compile cleanly with `qcc -Vgcc_ntox86_64` via `Makefile` and `_Static_assert` checks pass (or unrun build is explicitly reported).
3. No blocking I/O, `printf`, or downstream IPC wait sits inside `actuator_ctrl_thr`'s measured critical path.
4. Both Baseline (expected fault) and QNX Resolution (expected pass) behaviors remain intact for affected `TC-*` cases.
5. `SIGINT`/`SIGTERM` cleanup and `_PULSE_CODE_DISCONNECT` handling remain intact with no leaked resources.
6. `REQUIREMENTS.md` and `include/iaq_protocol.h` stay synchronized with any interface or timing change.
7. Final summary lists files changed, commands/tests executed (honestly noting any unrun target checks), assumptions, and open questions.
