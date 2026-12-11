#!/usr/bin/env python3
"""
host/single_window_demo.py
Single-Window 4-Module Live QNX SIL Integration & Concurrency Demo Orchestrator
Owner: Lee Ming Da (Member 4 — Analytics, Offloader & Fault-Injection Lead)

Runs ALL 3 real QNX Neutrino 8.0 processes natively on the VirtualBox target VM
(via QNX SDP 8.0 qconn / ntox86_64-gdb) while listening on the Windows 11 Host
UDP socket, multiplexing color-coded live logs into ONE terminal window for a
clean 2.5-minute live presentation:
  - Process 1 (sensor_node):         Gan (sensors/filter/RB) + Tan (actuator/WD) + Lee (local_drain)
  - Process 2 (ipc_security_broker): Alfred (name_attach, Auth/CRC-32/Replay, MsgDeliverEvent)
  - Process 3 (telemetry_client):    Lee (event-driven pull, fault-injection CLI, BSD UDP JSON)
  - Windows 11 Host:                 Lee (real-time UDP dashboard + CSV logger)
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

from udp_dashboard import (
    CSV_COLUMNS,
    TelemetryStats,
    build_local_trend_summary,
    format_stream_line,
    normalize_packet,
)

# Enable ANSI colors on Windows 11 PowerShell / conhost
if os.name == "nt":
    os.system("")

ANSI_RESET = "\033[0m"
ANSI_BOLD = "\033[1m"
ANSI_CYAN = "\033[96m"     # Process 2: Broker (Alfred)
ANSI_GREEN = "\033[92m"    # Windows UDP Dashboard (Lee)
ANSI_YELLOW = "\033[93m"   # Process 1: Sensor Node (Gan + Tan + Lee)
ANSI_MAGENTA = "\033[95m"  # Process 3: Telemetry Client / Fault CLI (Lee)
ANSI_BLUE = "\033[94m"     # Stage headers

print_lock = threading.Lock()


def cprint(tag: str, color: str, line: str) -> None:
    with print_lock:
        print(f"{color}{tag:<14}{ANSI_RESET} {line}", flush=True)


def banner(title: str) -> None:
    with print_lock:
        print(f"\n{ANSI_BOLD}{ANSI_BLUE}{'=' * 98}", flush=True)
        print(f" {title}", flush=True)
        print(f"{'=' * 98}{ANSI_RESET}", flush=True)


def build_qnx_env(qnx_base: str) -> Dict[str, str]:
    base = qnx_base.rstrip("\\/")
    env = os.environ.copy()
    qnx_host = f"{base}/host/win64/x86_64"
    qnx_target = f"{base}/target/qnx"
    user_home = str(Path.home())
    qnx_cfg = os.path.join(user_home, ".qnx")
    env["QNX_BASE"] = base
    env["QNX_HOST"] = qnx_host
    env["QNX_TARGET"] = qnx_target
    env["QNX_CONFIGURATION"] = qnx_cfg
    env["QNX_CONFIGURATION_EXCLUSIVE"] = qnx_cfg
    env["PATH"] = (
        f"{qnx_host}/usr/bin;{base}/host/common/bin;" + env.get("PATH", "")
    )
    return env


def build_qnx_gdb_argv(
    qnx_base: str,
    vm_ip: str,
    local_bin: str,
    remote_bin: str,
    run_args: str,
    upload: bool = False,
) -> List[str]:
    base = qnx_base.rstrip("\\/")
    gdb_exe = os.path.join(base, "host", "win64", "x86_64", "usr", "bin", "ntox86_64-gdb.exe")
    argv = [gdb_exe, "--batch", "-ex", f"target qnx {vm_ip}:8000"]
    if upload:
        argv.extend(["-ex", f"upload {local_bin} {remote_bin}"])
    argv.extend(
        [
            "-ex",
            f"file {local_bin}",
            "-ex",
            f"set nto-executable {remote_bin}",
            "-ex",
            f"run {run_args}" if run_args else "run",
            "-ex",
            "quit",
        ]
    )
    return argv


class QnxRemoteProcess:
    """Manages a live remote QNX process over qconn via ntox86_64-gdb."""

    def __init__(
        self,
        tag: str,
        color: str,
        qnx_base: str,
        vm_ip: str,
        local_bin: str,
        remote_bin: str,
        run_args: str,
        max_lines: int = 40,
    ) -> None:
        self.tag = tag
        self.color = color
        self.argv = build_qnx_gdb_argv(qnx_base, vm_ip, local_bin, remote_bin, run_args)
        self.env = build_qnx_env(qnx_base)
        self.max_lines = max_lines
        self.lines_printed = 0
        self.proc: Optional[subprocess.Popen[str]] = None
        self._reader: Optional[threading.Thread] = None

    def start(self) -> None:
        self.proc = subprocess.Popen(
            self.argv,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self._reader = threading.Thread(target=self._pump_stdout, daemon=True)
        self._reader.start()

    def _pump_stdout(self) -> None:
        assert self.proc and self.proc.stdout
        noise_prefixes = (
            "MsgNak received",
            "Remote target is",
            "Loading libc++",
            "Remote: /tmp/",
            "[New pid ",
            "[Inferior ",
            "No inferior.",
        )
        for raw in self.proc.stdout:
            s = raw.strip()
            if not s or any(s.startswith(p) for p in noise_prefixes):
                continue
            self.lines_printed += 1
            important = any(
                k in s
                for k in (
                    "Summary",
                    "RESULT",
                    "PASS",
                    "MISS",
                    "Step ",
                    "Attached channel",
                    "Connected to",
                    "Starting integrated",
                    "Cycles",
                    "R1 (",
                    "Drained packets",
                    "Broker STATUS_OK",
                    "Broker CRC errors",
                )
            )
            if self.max_lines <= 0 or self.lines_printed <= self.max_lines or important:
                cprint(self.tag, self.color, s)
            elif self.lines_printed == self.max_lines + 1:
                cprint(self.tag, self.color, "... (live stream active; throttling console lines for clarity)")

    def wait(self, timeout: Optional[float] = None) -> int:
        if not self.proc:
            return 0
        try:
            return self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.stop()
            return -1

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(self.proc.pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )


class LiveUdpReceiver(threading.Thread):
    """In-window Windows 11 Host UDP JSON Dashboard & CSV Logger."""

    def __init__(self, bind_host: str, port: int, csv_path: str) -> None:
        super().__init__(daemon=True)
        self.bind_host = bind_host
        self.port = port
        self.csv_path = csv_path
        self.stats = TelemetryStats()
        self.stage_shown = 0
        self.max_show_per_stage = 8
        self.last_alert_shown = False
        self.stop_event = threading.Event()
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.settimeout(0.3)
        self.sock.bind((bind_host, port))

    def run(self) -> None:
        path = Path(self.csv_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        write_hdr = not path.exists() or path.stat().st_size == 0
        with path.open("a", newline="", encoding="utf-8") as fp:
            writer = csv.DictWriter(fp, fieldnames=CSV_COLUMNS)
            if write_hdr:
                writer.writeheader()
                fp.flush()

            while not self.stop_event.is_set():
                try:
                    data, addr = self.sock.recvfrom(4096)
                except socket.timeout:
                    continue
                except OSError:
                    break

                src = f"{addr[0]}:{addr[1]}"
                try:
                    rec = normalize_packet(json.loads(data.decode("utf-8", errors="replace")))
                except (ValueError, TypeError):
                    continue

                self.stats.update(rec)
                is_notable = (
                    (rec["fan_state"] != "OFF" and not self.last_alert_shown)
                    or rec["crc_errors"] > 0
                    or rec["auth_errors"] > 0
                    or rec["replay_errors"] > 0
                )
                if rec["fan_state"] != "OFF":
                    self.last_alert_shown = True
                if self.stage_shown < self.max_show_per_stage or is_notable:
                    cprint("[WIN-UDP]", ANSI_GREEN, format_stream_line(rec, src))
                    self.stage_shown += 1
                elif self.stage_shown == self.max_show_per_stage:
                    cprint(
                        "[WIN-UDP]",
                        ANSI_GREEN,
                        "... (continuing UDP CSV capture in background)",
                    )
                    self.stage_shown += 1
                row: Dict[str, object] = {
                    "host_iso_time": datetime.now().isoformat(timespec="milliseconds"),
                    "src_addr": src,
                }
                row.update(rec)
                writer.writerow(row)
                fp.flush()

    def reset_stage_view(self) -> None:
        self.stage_shown = 0
        self.last_alert_shown = False

    def close(self) -> None:
        self.stop_event.set()
        try:
            self.sock.close()
        except OSError:
            pass


def pause_if_interactive(auto_mode: bool, prompt: str) -> None:
    if auto_mode:
        time.sleep(0.8)
        return
    with print_lock:
        input(f"\n{ANSI_BOLD}>>> Press [ENTER] to run {prompt}... {ANSI_RESET}")


def clean_stale_qnx_procs(qnx_base: str, vm_ip: str) -> None:
    """Slay any leftover broker/sensor_node/telemetry_client from prior runs."""
    argv = build_qnx_gdb_argv(
        qnx_base,
        vm_ip,
        "bin/telemetry_client",
        "/proc/boot/slay",
        "-f ipc_security_broker sensor_node telemetry_client",
    )
    subprocess.run(
        argv,
        env=build_qnx_env(qnx_base),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Single-Window 4-Module QNX Live Integration Demo"
    )
    p.add_argument("--vm-ip", default="192.168.89.3", help="QNX VM IP (default: 192.168.89.3)")
    p.add_argument("--host-ip", default="192.168.89.1", help="Windows Host-Only IP (default: 192.168.89.1)")
    p.add_argument("--udp-port", type=int, default=5555, help="Windows UDP port (default: 5555)")
    p.add_argument("--sdp-bat", default=r"C:\Users\User\qnx800", help="Path to QNX SDP 8.0 install directory")
    p.add_argument("--csv", default="logs/udp_telemetry.csv", help="CSV output path")
    p.add_argument("--upload", action="store_true", help="Upload fresh bin/* to QNX /tmp before starting")
    p.add_argument("--auto", action="store_true", help="Run all 4 stages automatically without waiting for ENTER")
    return p.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    qnx_base = args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/")

    banner(
        f"QNX Neutrino 8.0 SIL — 4-Module Single-Window Integration Demo "
        f"(VM {args.vm_ip} -> Host {args.host_ip}:{args.udp_port})"
    )

    if args.upload:
        cprint("[DEPLOY]", ANSI_BLUE, f"Uploading 3 QNX binaries to {args.vm_ip}:/tmp ...")
        for name in ("ipc_security_broker", "sensor_node", "telemetry_client"):
            up_argv = build_qnx_gdb_argv(
                qnx_base, args.vm_ip, f"bin/{name}", f"/tmp/{name}", "--help", upload=True
            )
            subprocess.run(
                up_argv,
                env=build_qnx_env(qnx_base),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

    clean_stale_qnx_procs(qnx_base, args.vm_ip)

    udp_rx = LiveUdpReceiver(args.host_ip, args.udp_port, args.csv)
    udp_rx.start()
    cprint("[WIN-UDP]", ANSI_GREEN, f"Listening on {args.host_ip}:{args.udp_port} (CSV -> {args.csv})")

    broker: Optional[QnxRemoteProcess] = None
    client: Optional[QnxRemoteProcess] = None

    try:
        # ---------------------------------------------------------------------
        # STAGE 1: Full 4-Module End-to-End Integration (QNX Resolution)
        # ---------------------------------------------------------------------
        pause_if_interactive(args.auto, "Stage 1: Full 4-Module End-to-End Pipeline (Gan + Tan + Alfred + Lee)")
        banner("STAGE 1/4: Live 3-Process QNX Pipeline -> Windows UDP Dashboard (QNX_RESOLUTION)")

        broker = QnxRemoteProcess(
            "[P2-BROKER]",
            ANSI_CYAN,
            args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/"),
            args.vm_ip,
            "bin/ipc_security_broker",
            "/tmp/ipc_security_broker",
            "--mode=resolution",
            max_lines=14,
        )
        broker.start()
        time.sleep(1.2)

        client = QnxRemoteProcess(
            "[P3-CLIENT]",
            ANSI_MAGENTA,
            args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/"),
            args.vm_ip,
            "bin/telemetry_client",
            "/tmp/telemetry_client",
            f"--udp-host={args.host_ip} --udp-port={args.udp_port} --quiet",
            max_lines=12,
        )
        client.start()
        time.sleep(1.2)

        sensor_live = QnxRemoteProcess(
            "[P1-SENSOR]",
            ANSI_YELLOW,
            args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/"),
            args.vm_ip,
            "bin/sensor_node",
            "/tmp/sensor_node",
            "--mode=resolution --test=live --duration=3",
            max_lines=25,
        )
        sensor_live.start()
        sensor_live.wait(timeout=12.0)
        time.sleep(0.8)

        # ---------------------------------------------------------------------
        # STAGE 2: Fault-Injection CLI — TC-05 Security Auth & Replay Checks
        # ---------------------------------------------------------------------
        pause_if_interactive(args.auto, "Stage 2: TC-05 Security Gateway Auth & Replay Fault Injection")
        banner("STAGE 2/4: Fault-Injection CLI — Forged Auth Token & Replayed Sequence (TC-05)")
        udp_rx.reset_stage_view()
        broker.lines_printed = 0

        # Reset broker sequence state cleanly before standalone TC-05 injection
        QnxRemoteProcess(
            "[P3-FAULT]",
            ANSI_MAGENTA,
            args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/"),
            args.vm_ip,
            "bin/telemetry_client",
            "/tmp/telemetry_client",
            "--mode=resolution --inject=mode",
            max_lines=0,
        )
        reset_sec = QnxRemoteProcess(
            "[P3-FAULT]",
            ANSI_MAGENTA,
            args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/"),
            args.vm_ip,
            "bin/telemetry_client",
            "/tmp/telemetry_client",
            "--mode=resolution --inject=mode",
            max_lines=2,
        )
        reset_sec.start()
        reset_sec.wait(timeout=6.0)

        sec_fault = QnxRemoteProcess(
            "[P3-FAULT]",
            ANSI_MAGENTA,
            args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/"),
            args.vm_ip,
            "bin/telemetry_client",
            "/tmp/telemetry_client",
            f"--inject=security --udp-host={args.host_ip} --udp-port={args.udp_port}",
            max_lines=25,
        )
        sec_fault.start()
        sec_fault.wait(timeout=10.0)
        time.sleep(0.6)

        # ---------------------------------------------------------------------
        # STAGE 3: Scenario 2 Race Condition (Baseline Torn Read vs Resolution)
        # ---------------------------------------------------------------------
        pause_if_interactive(args.auto, "Stage 3: Scenario 2 Torn-Read Race (Baseline vs QNX Resolution)")
        banner("STAGE 3/4: Scenario 2 — Unlocked Torn-Read CRC Failures (TC-03) vs Mutex Resolution (TC-04)")
        udp_rx.reset_stage_view()
        broker.lines_printed = 0

        mode_base = QnxRemoteProcess(
            "[P3-FAULT]",
            ANSI_MAGENTA,
            args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/"),
            args.vm_ip,
            "bin/telemetry_client",
            "/tmp/telemetry_client",
            "--mode=baseline --inject=mode",
            max_lines=2,
        )
        mode_base.start()
        mode_base.wait(timeout=6.0)

        race_base = QnxRemoteProcess(
            "[P3-FAULT]",
            ANSI_MAGENTA,
            args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/"),
            args.vm_ip,
            "bin/telemetry_client",
            "/tmp/telemetry_client",
            f"--mode=baseline --inject=race --count=200 --udp-host={args.host_ip} --udp-port={args.udp_port}",
            max_lines=15,
        )
        race_base.start()
        race_base.wait(timeout=15.0)

        # Reset broker mode to clean resolution and verify 200 packets with 0 CRC errors
        udp_rx.reset_stage_view()
        broker.lines_printed = 0
        mode_res = QnxRemoteProcess(
            "[P3-FAULT]",
            ANSI_MAGENTA,
            args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/"),
            args.vm_ip,
            "bin/telemetry_client",
            "/tmp/telemetry_client",
            "--mode=resolution --inject=mode",
            max_lines=10,
        )
        mode_res.start()
        mode_res.wait(timeout=8.0)

        race_res = QnxRemoteProcess(
            "[P3-FAULT]",
            ANSI_MAGENTA,
            args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/"),
            args.vm_ip,
            "bin/telemetry_client",
            "/tmp/telemetry_client",
            f"--mode=resolution --inject=race --count=200 --udp-host={args.host_ip} --udp-port={args.udp_port}",
            max_lines=15,
        )
        race_res.start()
        race_res.wait(timeout=15.0)

        # ---------------------------------------------------------------------
        # STAGE 4: Scenario 1 Priority Inversion (Baseline Miss vs PI Boost)
        # ---------------------------------------------------------------------
        pause_if_interactive(args.auto, "Stage 4: Scenario 1 Priority Inversion (Baseline Miss vs QNX PI Pass)")
        banner("STAGE 4/4: Scenario 1 — Priority Inversion Baseline Miss (TC-01) vs PTHREAD_PRIO_INHERIT (TC-02)")

        pi_base = QnxRemoteProcess(
            "[P1-PI-BASE]",
            ANSI_YELLOW,
            args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/"),
            args.vm_ip,
            "bin/sensor_node",
            "/tmp/sensor_node",
            "--mode=baseline --test=pi --cycles=5",
            max_lines=20,
        )
        pi_base.start()
        pi_base.wait(timeout=12.0)

        pi_res = QnxRemoteProcess(
            "[P1-PI-RES]",
            ANSI_YELLOW,
            args.sdp_bat.replace("qnxsdp-env.bat", "").rstrip("\\/"),
            args.vm_ip,
            "bin/sensor_node",
            "/tmp/sensor_node",
            "--mode=resolution --test=pi --cycles=20",
            max_lines=20,
        )
        pi_res.start()
        pi_res.wait(timeout=12.0)

    except KeyboardInterrupt:
        cprint("[DEMO]", ANSI_BLUE, "Interrupted by user — cleaning up QNX processes...")
    finally:
        if client:
            client.stop()
        if broker:
            broker.stop()
        clean_stale_qnx_procs(args.sdp_bat, args.vm_ip)
        time.sleep(0.4)
        udp_rx.close()
        banner("DEMO COMPLETE — Final Windows Host UDP Telemetry Summary")
        print(build_local_trend_summary(udp_rx.stats), flush=True)

    return 0


if __name__ == "__main__":
    sys.exit(main())
