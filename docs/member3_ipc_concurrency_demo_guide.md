# Member 3 (Alfred) — QNX IPC & Concurrency Demo Guide

**Module:** Process 2 — `ipc_security_broker` ([`src/broker/ipc_security_broker.c`](../src/broker/ipc_security_broker.c))  
**Concurrency Scenario:** Scenario 2 — Race Condition / Torn Read (`VER-03` & `VER-04` in [`REQUIREMENTS.md`](../REQUIREMENTS.md))  
**Target Platform:** QNX Neutrino RTOS 8.0 (`x86_64` VirtualBox VM `ubicomp`, Host-Only IP `192.168.56.106`)

---

## 1. Step-by-Step: How to Run the Demo

### Step 1 — Start the QNX VirtualBox VM (`ubicomp`)
1. Open **Oracle VirtualBox Manager**, select **`ubicomp`**, and click **Start**.
2. Wait for the QNX `ksh` root prompt (`#`).
3. Verify the Host-Only IP and `qconn` inside the VM console:
   ```sh
   ifconfig
   pidin | grep qconn
   ```
   Confirm `vtnet0` has a `192.168.56.x` address (e.g., `192.168.56.106`) and `qconn` is running on TCP port `8000`.
   > **Note:** If `vtnet0` has no `192.168.56.x` IP, ensure the VirtualBox Host-Only DHCP server is enabled and started (`VBoxManage dhcpserver start --interface="VirtualBox Host-Only Ethernet Adapter"`).

### Step 2 — Cross-Compile `ipc_security_broker` (Windows Host)
From the repository root (`C:\Users\Alfred\Desktop\Code\ubiquitous_DNF`) in PowerShell:
```powershell
cmd /c "call C:\Users\Alfred\qnx800\qnxsdp-env.bat && qcc -Vgcc_ntox86_64 -Wall -Wextra -std=gnu11 -O2 -g -Iinclude src/broker/ipc_security_broker.c -o bin/ipc_security_broker -lm"
```
This builds **`bin/ipc_security_broker`** and verifies the `_Static_assert` layout guards in `include/iaq_protocol.h`.

### Step 3 — Deploy & Launch on `ubicomp`
**Option A — VS Code QNX Toolkit (Recommended):**
1. Open the **QNX** sidebar → **QNX Targets** → connect to **`192.168.56.106`**.
2. Deploy `bin/ipc_security_broker` using **Run as QNX Application...** (or drag/upload it to `/tmp/ipc_security_broker` in the target filesystem view).
3. In the QNX console (`ubicomp`), run:
   ```sh
   /tmp/ipc_security_broker --demo
   ```

**Option B — `scp` + `ssh` (if using SSH password):**
```powershell
scp -c aes256-ctr -o MACs=hmac-sha2-256 bin/ipc_security_broker root@192.168.56.106:/tmp/ipc_security_broker
ssh -c aes256-ctr -o MACs=hmac-sha2-256 root@192.168.56.106 "/tmp/ipc_security_broker --demo"
```

### Step 4 — Use the Live Before / After Toggle
Once `--demo` starts, you will see the interactive presentation menu:
```text
[DEMO MENU] Live Presentation Toggle (Member 3 - ipc_security_broker)
  1 -> Run BEFORE (Baseline: Race Condition / Torn Reads)
  2 -> Run AFTER  (QNX Resolution: Mutex + Synchronous IPC)
  3 -> Run BOTH   (Side-by-side Before -> After)
  q -> Quit
```
- Press **`1`** to show the **BEFORE (Faulty / Baseline)** run: 200 packets sent over real QNX `MsgSend()`, triggering `STATUS_ERR_CRC (TORN READ!)` rejections.
- Press **`2`** to show the **AFTER (Fixed / QNX Resolution)** run: 200 packets sent with `pthread_mutex_t` (`PTHREAD_PRIO_INHERIT`) + synchronous QNX IPC, achieving **0 CRC errors**.
- Press **`3`** to run **BEFORE → AFTER** back-to-back for a quick side-by-side comparison.
- Press **`q`** to cleanly detach the QNX channel (`name_detach`) and print the final summary.

### Step 5 — Full 3-Process Integration Mode (Team Demo)
When running with Process 1 (`sensor_node`) and Process 3 (`telemetry_client`), launch without `--demo`:
```sh
./ipc_security_broker --mode=resolution
```
The broker also supports live mode switching from `telemetry_client` via `MSG_SET_MODE`.

---

## 2. What to Explain During Your Presentation

### Part 1 — Your Role: QNX IPC & Security Gateway (`ipc_security_broker`)
- **Microkernel Isolation:** In QNX Neutrino, sensors (`sensor_node`), security validation (`ipc_security_broker`), and telemetry offloading (`telemetry_client`) run as **separate memory-protected processes**.
- **QNX Native IPC Primitives Used:**
  - `name_attach("iaq_security_broker")` — registers a named channel in the QNX namespace so clients discover it via `name_open()`.
  - `MsgReceive()` / `MsgReply()` — synchronous, blocking client-server message passing.
  - `MsgDeliverEvent()` — pushes an asynchronous `SIGEV_PULSE` to wake `telemetry_client` immediately when a validated air-quality anomaly ($\text{CO}_2 > 1000\text{ ppm}$ or $\text{PM}_{2.5} > 35\text{ }\mu\text{g/m}^3$) arrives.
  - `_PULSE_CODE_DISCONNECT` — automatically calls `ConnectDetach()` and clears stale subscribers if a client crashes, preventing leaked connections.
- **Validation Pipeline (`FR-IPC-03`):** Every incoming `iaq_packet_t` (48-byte zero-padded struct) is checked in order:
  1. **Auth Token** (`0x514E5838` / `"QNX8"`) → `STATUS_ERR_AUTH`
  2. **CRC-32 Integrity** (computed by the producer over bytes `0..43`) → `STATUS_ERR_CRC`
  3. **Monotonic Sequence Number** (`seq_num > last_valid_seq`) → `STATUS_ERR_REPLAY`

### Part 2 — BEFORE (Press `1`): How Concurrency Breaks It
- **The Concurrency Bug (Scenario 2 — Race Condition / Torn Read):**
  - A producer thread updates the shared 48-byte `iaq_packet_t` struct **without a mutex**, while a reader thread copies the struct verbatim and sends it to `ipc_security_broker` via `MsgSend()`.
  - Because writing 48 bytes is **not atomic**, the reader can preempt the writer mid-update (simulated deterministically with `sched_yield()` between writing `seq_num`/`co2_ppm` and updating `crc32`).
  - The result is a **torn read**: new sensor data mixed with an old CRC-32 (or mismatched timestamps and $\text{CO}_2$ readings).
- **What the Audience Sees:**
  - `ipc_security_broker` detects the corrupted packets in real time and rejects them with **`STATUS_ERR_CRC (TORN READ!)`**.
  - Point to the summary: **`CRC Errors (Torn) > 0`** — proving that without synchronization, corrupted telemetry enters the IPC pipeline.

### Part 3 — AFTER (Press `2`): How QNX Fixes It
- **Single-Variable Fix:**
  - Keep the exact same QNX `MsgSend()` / `MsgReceive()` / `MsgReply()` transport, and toggle **only** the shared-buffer synchronization: wrap both the writer and reader critical sections with `pthread_mutex_t` configured with **`PTHREAD_PRIO_INHERIT`**.
  - Because `MsgSend()` is synchronous, the sender's local copy is transferred atomically to the broker and verified before `MsgReply()` unblocks the caller.
- **What the Audience Sees:**
  - **`Accepted (OK): 200`**
  - **`CRC Errors (Torn): 0 <-- FIXED (0 TORN READS)!`**

### Part 4 — Quick Q&A Talking Points
- **Why compute CRC-32 on the producer instead of the sender?** If the sender recomputed CRC-32 after copying a torn struct, it would hide the corruption by sealing bad data with a valid CRC. Computing CRC-32 at the producer lets `ipc_security_broker` catch torn reads immediately.
- **What about Priority Inversion across IPC?** QNX `name_attach()` channels automatically implement **IPC priority inheritance (priority float)**: during `MsgReceive()`–`MsgReply()`, the broker thread inherits the calling client's priority, preventing a low-priority client from blocking a higher-priority sender.
