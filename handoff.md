# Team Interface Handoff — P1 (Gan Rui En) to Tan, Alfred & Lee

**Author:** Gan Rui En (P1 — Edge Sensor & Context-Awareness Lead)  
**Branch:** `edge-sensor-and-context-awareness-lead` *(Ready for PR review & integration with `origin/main`)*  
**Date:** 2026-12-11  
**Effective Submission Deadline:** Sunday, 13 December 2026, 23:59  
**Authoritative Spec:** [`REQUIREMENTS.md`](REQUIREMENTS.md) | [`AGENTS.md`](AGENTS.md)

## Status & Pre-Integration Strategy

P1's Edge Sensor & Context-Awareness modules (`src/sensor_node/filter.c`, `src/sensor_node/ring_buffer.c`, `src/sensor_node/sensors.c`, `src/sensor_node/mock_dataset.h`) are implemented and cross-compiled cleanly against `origin/main`'s canonical contracts (`include/iaq_protocol.h`, `include/sensor_node_ctx.h`, `Makefile`) and are **ready for PR integration**.

Each team member can continue validating their own modules with local mocks and then swap directly onto Gan's live sensor threads using the exact canonical symbols below.

---

## 1. Frozen Shared Contract (`include/iaq_protocol.h` on `origin/main`)

All 4 members compile against this exact 48-byte binary layout and constants from `include/iaq_protocol.h`:

```c
#include <stdint.h>
#include <stddef.h>

#define IAQ_BROKER_NAME            "iaq_security_broker"
#define IAQ_AUTH_TOKEN             0x514E5838U /* "QNX8" simulated access token */
#define IAQ_RING_BUFFER_CAPACITY   32U         /* >= 32 slots */

/* Safety & Comfort Thresholds */
#define IAQ_CO2_ALERT_PPM          1000.0f
#define IAQ_CO2_CLEAR_PPM          900.0f      /* Hysteresis clear (>= 3 consecutive samples) */
#define IAQ_PM25_ALERT_UGM3        35.0f
#define IAQ_PM25_CLEAR_UGM3        30.0f       /* Hysteresis clear (>= 3 consecutive samples) */
#define IAQ_HUMIDITY_COMFORT_PCT   70.0f
#define IAQ_TEMP_COMFORT_C         30.0f
#define IAQ_HYSTERESIS_CLEAR_COUNT 3

/* Message Types (enum iaq_msg_type) */
/* MSG_IAQ_SUBMIT = 1, MSG_IAQ_FETCH = 2, MSG_SUBSCRIBE_EVENT = 3, MSG_SET_MODE = 4 */

/* Packet Flags (bitmask) */
#define IAQ_FLAG_CO2_ALERT         (1U << 0) /* CO2 > 1000 ppm */
#define IAQ_FLAG_PM25_ALERT        (1U << 1) /* PM2.5 > 35 ug/m3 */
#define IAQ_FLAG_COMFORT_FAN       (1U << 2) /* RH > 70% or Temp > 30 C (no hard alert) */
#define IAQ_FLAG_BASELINE          (1U << 3) /* Running in Baseline (faulty) mode */

/* Broker Reply Status Codes (enum iaq_status_code) */
/* STATUS_OK = 0, STATUS_ERR_AUTH = 1, STATUS_ERR_CRC = 2, STATUS_ERR_REPLAY = 3,
 * STATUS_ERR_EMPTY = 4, STATUS_ERR_PARAM = 5 */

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
    uint32_t crc32;           /* CRC-32 computed by producer over offset 0..43 (44 bytes) */
} iaq_packet_t;

_Static_assert(sizeof(iaq_packet_t) == 48, "iaq_packet_t size/padding mismatch");
_Static_assert(offsetof(iaq_packet_t, crc32) == 44, "crc32 offset mismatch");
```

**Mandatory Packet Hygiene Rules:**
1. Always `memset(&pkt, 0, sizeof(pkt))` before filling fields.
2. Compute `crc32` via `iaq_packet_crc32(&pkt)` (calls `iaq_crc32_compute(pkt, offsetof(iaq_packet_t, crc32))`, i.e., IEEE 802.3 CRC-32 `0xEDB88320` over bytes `0..43`).

---

## 2. Handoff → Tan (Actuator & Watchdog: `actuator.c`, `watchdog.c`)

### What Gan's Sensor Threads Provide (via `include/sensor_node_ctx.h` & `src/sensor_node/sensors.h`)
Gan's `co2_sensor_thr` (`IAQ_PRIO_CO2 = 16`, 50 ms), `pm25_sensor_thr` (`IAQ_PRIO_PM25 = 15`, 50 ms), and `temp_hum_sensor_thr` (`IAQ_PRIO_TEMP_HUM = 14`, 100 ms) operate directly on `sensor_node_ctx_t` from `include/sensor_node_ctx.h`:

- **Shared Lock (`iaq_sync_lock_t`):** All sensor threads lock/unlock `ctx->state_lock` via `iaq_sync_lock(&ctx->state_lock)` / `iaq_sync_unlock(&ctx->state_lock)` (supporting `SYNC_PROTO_PI_MUTEX`, `SYNC_PROTO_NONE_MUTEX`, `SYNC_PROTO_BINARY_SEM`, and `SYNC_PROTO_UNLOCKED`).
- **Latest Environmental State:** Updated in `ctx->latest_state` under `ctx->state_lock` with `co2_ppm`, `pm25_ugm3`, `temp_c`, `humidity_pct`, and computed `flags` (`IAQ_FLAG_CO2_ALERT`, `IAQ_FLAG_PM25_ALERT`, `IAQ_FLAG_COMFORT_FAN`, `IAQ_FLAG_BASELINE`).
- **Edge-Triggered Wakeup:** On `NORMAL -> ALERT` crossing (and at most once every 500 ms while staying in `ALERT`), Gan captures `t0_cycles = ClockCycles()` and `t0_ns = iaq_monotonic_ns()` and calls:
  ```c
  actuator_signal_anomaly(ctx, cycle_id, t0_cycles, t0_ns);
  ```
- **Watchdog Heartbeats:** Gan increments `ctx->heartbeats[WD_THR_CO2]` (every 50 ms, unless `sub.fault_stall_co2 != 0` for `TC-06`), `ctx->heartbeats[WD_THR_PM25]` (every 50 ms), and `ctx->heartbeats[WD_THR_TEMP_HUM]` (every 100 ms) via `atomic_fetch_add_explicit(..., 1, memory_order_relaxed)`.
- **Weak Fallback Note:** `src/sensor_node/main.c` currently defines `__attribute__((weak))` local fallbacks for `iaq_sync_*`, `iaq_pin_to_core0()`, `iaq_monotonic_ns()`, and `actuator_signal_anomaly()` so P1's branch builds standalone; Tan's strong definitions in `actuator.c` override them cleanly at integration.

---

## 3. Handoff → Alfred (IPC Security Broker: `ipc_security_broker.c`)

### What Gan's Producer Guarantees on Every Packet
- **Channel:** Register `name_attach(NULL, IAQ_BROKER_NAME, 0)`.
- **Producer-Side CRC:** `rb_push_with_crc()` computes `pkt->crc32 = iaq_packet_crc32(pkt)` (44 bytes: `0..43`) and stores it in the ring-buffer slot. Lee's `local_drain_thr` pops the slot verbatim via `rb_pop_verbatim()` **without recomputing `crc32`** and sends it via `MsgSend(MSG_IAQ_SUBMIT)`.
- **Validation Order Expected in `ipc_security_broker`:**
  1. `pkt.auth_token != IAQ_AUTH_TOKEN` → reply `STATUS_ERR_AUTH`, increment `auth_fail_count`.
  2. `iaq_packet_crc32(&pkt) != pkt.crc32` → reply `STATUS_ERR_CRC`, increment `crc_fail_count` (catches Scenario 2 torn reads in `TC-03`).
  3. `pkt.seq_num <= last_valid_seq` → reply `STATUS_ERR_REPLAY`, increment `replay_fail_count`.
  4. Otherwise → store validated packet, update `last_valid_seq`, reply `STATUS_OK`, and if `IAQ_FLAG_CO2_ALERT | IAQ_FLAG_PM25_ALERT` is set, notify subscribed `telemetry_client` via `MsgDeliverEvent()`.
- **Lifecycle:** Handle `_PULSE_CODE_DISCONNECT` with `ConnectDetach(msg.pulse.scoid)` and clear stale subscribers.

---

## 4. Handoff → Lee (`local_drain.c`, `telemetry_client.c`, `host/udp_dashboard.py`)

### 4.1 Ring Buffer & Scenario 1 (PI) Handshake (`local_drain.c`)
- **Ring Buffer API (`src/sensor_node/ring_buffer.h`, capacity `IAQ_RING_BUFFER_CAPACITY = 32`):**
  ```c
  void rb_init(iaq_ring_buffer_t *rb, iaq_sync_lock_t *lock);
  void rb_push_with_crc(iaq_ring_buffer_t *rb, iaq_packet_t *pkt, int use_lock, int inject_yield);
  int  rb_pop_verbatim(iaq_ring_buffer_t *rb, iaq_packet_t *out_pkt, int use_lock);
  ```
  - `rb_pop_verbatim()` returns `1` if a packet was popped, `0` if empty, and copies slot bytes verbatim (MUST NOT recompute `crc32`).
  - In **Scenario 2 Baseline (`TC-03`)**, `use_lock = 0` while `rb_push_with_crc(..., 0, 1)` injects a compiler barrier + `sched_yield()` between writing bytes `0..43` and writing `crc32`.
- **Scenario 1 (PI) Instant-Wakeup Handshake (`TC-01` / `TC-02`):**
  1. `local_drain_thr` (`IAQ_PRIO_LOCAL_DRAIN = 10`) calls `iaq_sync_lock(&ctx->state_lock)`.
  2. When `sub.pi_fault_armed == 1`, `local_drain_thr` posts `sem_post(&ctx->sem_med_start)`.
  3. `co2_sensor_thr` (`IAQ_PRIO_CO2 = 16`) is blocked on `sem_timedwait_monotonic(&ctx->sem_med_start, 50 ms)` and wakes **immediately** (preempting `P=10` mid-critical-section), calls `actuator_signal_anomaly(...)`, and runs a **mutex-free** 20 ms CPU busy loop *outside* `ctx->state_lock`.
  4. `local_drain_thr` completes its ~1.5 ms simulated buffer work inside `ctx->state_lock` and calls `iaq_sync_unlock(&ctx->state_lock)`.

### 4.2 Host UDP Dashboard JSON Schema (`host/udp_dashboard.py`, `IF-02`)
Listen on `192.168.56.1:<port>` (recommended port `5005`) matching these exact keys:

| Key | Type | Values / Units |
| :--- | :--- | :--- |
| `seq` | `uint32` | Monotonic packet sequence number |
| `ts_ns` | `uint64` | `CLOCK_MONOTONIC` timestamp (ns) |
| `co2` | `float` | Filtered $\text{CO}_2$ (ppm) |
| `pm25` | `float` | Filtered $\text{PM}_{2.5}$ ($\mu\text{g/m}^3$) |
| `temp` | `float` | Filtered Temperature ($^\circ\text{C}$) |
| `hum` | `float` | Filtered Relative Humidity ($\%$) |
| `fan_state` | `string` | `"OFF"`, `"LOW"`, `"MEDIUM"`, `"MAX"` |
| `alarm` | `bool` | `true` / `false` |
| `mode` | `string` | `"baseline"` / `"resolution"` |
| `wcrt_us` | `uint64` | Actuator $R_1$ latency ($\mu\text{s}$) |
| `deadline_misses` | `uint32` | Cumulative count of $R_1 > 10\text{ ms}$ |
| `crc_errors` | `uint32` | Broker `crc_fail_count` |
| `auth_errors` | `uint32` | Broker `auth_fail_count` |
| `replay_errors` | `uint32` | Broker `replay_fail_count` |

---

## 5. Integration Swap Checklist (PR Merge → Live on `vm1`)

1. **Merge PR** from `edge-sensor-and-context-awareness-lead` into `main` (zero modifications to shared `include/iaq_protocol.h`, `include/sensor_node_ctx.h`, `Makefile`, `.gitignore`, or `REQUIREMENTS.md`).
2. **Wire Process 1 (`src/sensor_node/main.c`):** Connect `sensors_start()` / `sensors_join()` alongside Tan's `actuator_ctrl_thr` + `watchdog_thr` and Lee's `local_drain_thr` (Tan's strong `actuator.c` symbols automatically override `main.c`'s temporary weak fallbacks).
3. **Launch order on `vm1`:** `./bin/ipc_security_broker` → `./bin/sensor_node --mode=resolution` → `./bin/telemetry_client`, with `python host/udp_dashboard.py` listening on Windows.
4. **Run verification suite (`REQUIREMENTS.md` §6.3):** Confirm `TC-01` & `TC-02` (capture `traces/pi_baseline.kev` & `traces/pi_resolution.kev`), `TC-03` & `TC-04` (CRC torn-read vs. 0 errors), and `TC-05`–`TC-08`.
5. **Verify Git commit balance:** Run `git shortlog -sn` before packaging the submission ZIP.
