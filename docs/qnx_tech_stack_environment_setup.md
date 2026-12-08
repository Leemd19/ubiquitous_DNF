# QNX Neutrino 8.0 Tech Stack & Development Environment Setup

## 1. Tech Stack Overview

This document outlines the software architecture, virtualization setup, and cross-compilation toolchain configured for **QNX Neutrino RTOS 8.0** Software-in-the-Loop (SIL) development on a Windows 11 host.

| Layer / Component | Tool / Version | Role & Purpose |
| :--- | :--- | :--- |
| **Host Operating System** | Windows 11 (`x86_64`) | Host development machine running virtualization and IDEs. |
| **Hypervisor** | Oracle VirtualBox | Runs the virtualized QNX Neutrino `x86_64` target environment. |
| **Target RTOS** | QNX Neutrino 8.0.0 (`x86_64`) | Microkernel real-time operating system (`vm1`) running target binaries. |
| **SDK & Toolchain** | QNX Software Development Platform (SDP) 8.0 | Provides `qcc` cross-compilers, system headers, and `mkqnximage` utility. |
| **Package & License Manager** | QNX Software Center (myQNX) | Manages non-commercial QNX Everywhere license and SDP/IDE installations. |
| **Primary IDE (Alternative)** | QNX Momentics IDE 8.0.3 | Eclipse-based native QNX IDE used for initial VM image generation and profiling. |
| **Primary Code Editor** | Visual Studio Code + QNX Toolkit & C/C++ | Lightweight cross-development editor for building, deploying, and debugging via `qconn`. |
| **Target Debug Protocol** | `qconn` (TCP Port `8000`) over Host-Only Network | Handles binary transfer, process inspection, and remote execution (`192.168.56.x`). |

---

## 2. Step-by-Step Installation & Provisioning

### Phase 1: Licensing & QNX SDP 8.0 Installation
1. **License Activation:**
   * Register a **myQNX** account and claim the free non-commercial **QNX Everywhere (SDP 8.0)** license.
   * Assign the license to your user account in the **myQNX License Manager**.
2. **QNX Software Center Setup:**
   * Sign in to **QNX Software Center**.
   * Create a dedicated installation profile pointing to a standalone directory (e.g., `C:\Users\<username>\qnx800`) rather than a standalone Momentics-only directory.
   * Install **QNX® Software Development Platform 8.0** (which bundles the `x86_64` target runtime, cross-compiler toolchain, `mkqnximage`, and Momentics IDE).

### Phase 2: Windows Host Security Configuration
* **Disable Smart App Control:** Windows 11 Smart App Control blocks unsigned QNX build utilities (`bash.exe`, `mkqnximage`) during image generation.
  * Navigate to **Windows Security > App & browser control > Smart App Control settings** and set it to **Off** *(Note: This setting cannot be re-enabled without resetting Windows)*.

### Phase 3: Generating the QNX VirtualBox VM
Unlike legacy QNX 6.x releases, QNX SDP 8.0 builds its virtual machine image directly from the host SDK:
1. Open **Oracle VirtualBox Manager** (keep it running in the background; do not manually create an empty VM).
2. Launch **QNX Momentics IDE 8.0.3** and open **New Launch Target > QNX Virtual Machine Target**.
3. Configure the target parameters:
   * **Target Name:** `vm1`
   * **VM Platform:** `vbox`
   * **CPU Architecture:** `x86_64`
   * **QNX SDP Installation:** `C:\Users\<username>\qnx800`
4. Click **Finish**. The IDE executes:
   ```bash
   mkqnximage --noprompt --hostname=vm1 --type=vbox --arch=x86_64
   ```
   This builds the `.vdi` virtual disk and automatically registers `vm1` inside VirtualBox.

### Phase 4: Booting & Network Verification
1. In **Oracle VirtualBox Manager**, select `vm1` and click **Start**.
2. The VM automatically logs into the `ksh` shell as `root` (indicated by the `#` prompt; no password required).
3. Verify network connectivity and the target agent inside the QNX console:
   ```sh
   uname -a
   ifconfig
   pidin | grep qconn
   ```
   * Note the Host-Only adapter (`vtnet0`) IPv4 address (e.g., `192.168.56.102` or `192.168.56.103`).

---

## 3. Visual Studio Code Integration Workflow

To develop, compile, and deploy directly from VS Code instead of Momentics IDE:

### 1. Required Extensions
Install the following extensions from the VS Code Marketplace:
* **QNX Toolkit** (BlackBerry QNX)
* **C/C++** (Microsoft — required for project generation and IntelliSense)

### 2. Configure User Settings (`settings.json`)
Ensure `Preferences: Open User Settings (JSON)` has valid JSON syntax (all Windows path backslashes escaped as `\\`) and includes the SDP path:
```json
{
    "qnx.sdpPath": "C:\\Users\\ganru\\qnx800"
}
```

### 3. Connect Target VM (`vm1`)
1. Open the **QNX** sidebar view (not *QNX System Profiler*).
2. Under **QNX Targets**, click **`+` (Add Target)** and enter the VM's Host-Only IP address (e.g., `192.168.56.103`).
3. Confirm the target connects and displays `PROPERTIES`, `FILESYSTEM`, `CORES`, and `PHYSICAL MEMORY`.

### 4. Project Creation, Build, and Execution
1. Open a dedicated, empty project folder (`File > Open Folder...`) and click **Trust** if prompted by VS Code Restricted Mode.
2. Under **QNX Commands > Projects**, select **Create new Project...** and choose **Simple Makefile** (or **QNX Recursive Makefile**) targeting `x86_64`.
3. Run **Build Active Project** to cross-compile with `qcc`.
4. Run **Run as QNX Application...** to deploy the binary over TCP port `8000` and execute it on `vm1`.

---

## 4. Troubleshooting Quick Reference

| Issue / Symptom | Root Cause | Resolution |
| :--- | :--- | :--- |
| `Available (1)` in QNX Software Center | Active profile points to a standalone IDE directory instead of a full SDP folder. | Create a new installation profile (`File > New Installation...`) at `C:\Users\<user>\qnx800`. |
| `Smart App Control has blocked part of this app` | Windows 11 blocks unsigned `bash.exe` / `mkqnximage` scripts during VM creation. | Turn **Off** Smart App Control in Windows Security and re-run the VM creation wizard. |
| `ksh: root: cannot execute` on VM boot | QNX development image auto-logs into `root`; typing `root` executes it as a command. | Proceed directly with shell commands (`ifconfig`, `uname -a`, etc.). |
| `Error: Unable to write into user settings` | Unescaped single backslash `\` in `settings.json` breaks JSON parsing. | Escape all Windows paths with double backslashes (`\\`) in `settings.json`. |
| `Failed to apply C/C++ settings` / `Restricted Mode` | Missing Microsoft `C/C++` extension or untrusted workspace folder. | Install the `C/C++` extension, open a clean folder, and click **Trust** on the workspace. |