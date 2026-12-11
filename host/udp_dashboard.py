#!/usr/bin/env python3
"""
host/udp_dashboard.py
Windows 11 Host-Only UDP Telemetry Listener, CSV Logger & Async Off-Path Summary
Owner: Lee Ming Da (Member 4 — Analytics, Offloader & Fault-Injection Lead)

Implements REQUIREMENTS.md:
  - FR-TEL-03 [SHOULD]: Lightweight Python UDP listener displaying real-time
    IAQ values, actuation latency (R_1), and broker integrity/security counters.
  - FR-TEL-03 [COULD]: Asynchronous host-side GenAI / analytical trend summary
    running strictly off-path without perturbing QNX real-time execution.
  - IF-02 [SHOULD]: Consumes UTF-8 JSON datagrams emitted by telemetry_client.

Default bind: 0.0.0.0:5555 (receives UDP datagrams sent to 192.168.56.1:5555
from QNX Neutrino 8.0 target vm1 over VirtualBox Host-Only adapter).
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import queue
import socket
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

# Environmental & Real-Time Thresholds (synchronized with include/iaq_protocol.h)
CO2_ALERT_PPM = 1000.0
PM25_ALERT_UGM3 = 35.0
TEMP_COMFORT_C = 30.0
HUM_COMFORT_PCT = 70.0
ACTUATOR_DEADLINE_US = 10000.0  # D_1 <= 10.0 ms (10,000 us)

CSV_COLUMNS = [
    "host_iso_time",
    "src_addr",
    "seq",
    "ts_ns",
    "co2",
    "pm25",
    "temp",
    "hum",
    "fan_state",
    "alarm",
    "mode",
    "wcrt_us",
    "deadline_misses",
    "crc_errors",
    "auth_errors",
    "replay_errors",
]


@dataclass
class TelemetryStats:
    """Rolling session statistics for console display and offline reporting."""

    packets_received: int = 0
    malformed_packets: int = 0
    co2_alerts: int = 0
    pm25_alerts: int = 0
    wcrt_samples_us: List[float] = field(default_factory=list)
    co2_samples: List[float] = field(default_factory=list)
    pm25_samples: List[float] = field(default_factory=list)
    last_record: Dict[str, Any] = field(default_factory=dict)
    start_monotonic: float = field(default_factory=time.monotonic)

    def update(self, rec: Dict[str, Any]) -> None:
        self.packets_received += 1
        self.last_record = rec

        co2 = float(rec.get("co2", 0.0))
        pm25 = float(rec.get("pm25", 0.0))
        wcrt = float(rec.get("wcrt_us", 0.0))

        self.co2_samples.append(co2)
        self.pm25_samples.append(pm25)
        if len(self.co2_samples) > 500:
            self.co2_samples.pop(0)
            self.pm25_samples.pop(0)

        if co2 > CO2_ALERT_PPM:
            self.co2_alerts += 1
        if pm25 > PM25_ALERT_UGM3:
            self.pm25_alerts += 1
        if wcrt > 0.0:
            self.wcrt_samples_us.append(wcrt)
            if len(self.wcrt_samples_us) > 500:
                self.wcrt_samples_us.pop(0)


def normalize_packet(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize incoming JSON fields against IF-02 schema defaults."""
    return {
        "seq": int(payload.get("seq", 0)),
        "ts_ns": int(payload.get("ts_ns", 0)),
        "co2": float(payload.get("co2", 0.0)),
        "pm25": float(payload.get("pm25", 0.0)),
        "temp": float(payload.get("temp", 0.0)),
        "hum": float(payload.get("hum", 0.0)),
        "fan_state": str(payload.get("fan_state", "OFF")),
        "alarm": str(payload.get("alarm", "OFF")),
        "mode": str(payload.get("mode", "QNX_RESOLUTION")),
        "wcrt_us": float(payload.get("wcrt_us", 0.0)),
        "deadline_misses": int(payload.get("deadline_misses", 0)),
        "crc_errors": int(payload.get("crc_errors", 0)),
        "auth_errors": int(payload.get("auth_errors", 0)),
        "replay_errors": int(payload.get("replay_errors", 0)),
    }


def build_local_trend_summary(stats: TelemetryStats) -> str:
    """Deterministic offline trend & RTOS verification summary (fallback when no API key)."""
    if stats.packets_received == 0:
        return "[Summary] No telemetry datagrams received in this session."

    rec = stats.last_record
    avg_co2 = statistics.mean(stats.co2_samples) if stats.co2_samples else 0.0
    max_co2 = max(stats.co2_samples) if stats.co2_samples else 0.0
    avg_pm25 = statistics.mean(stats.pm25_samples) if stats.pm25_samples else 0.0
    max_pm25 = max(stats.pm25_samples) if stats.pm25_samples else 0.0

    if stats.wcrt_samples_us:
        min_r1 = min(stats.wcrt_samples_us)
        avg_r1 = statistics.mean(stats.wcrt_samples_us)
        max_r1 = max(stats.wcrt_samples_us)
        r1_str = (
            f"min={min_r1:.1f} us, avg={avg_r1:.1f} us, max={max_r1:.1f} us "
            f"({'PASS <= 10ms' if max_r1 <= ACTUATOR_DEADLINE_US else 'DEADLINE MISS > 10ms'})"
        )
    else:
        r1_str = "no breach actuation cycles recorded yet"

    return (
        f"[Trend & RTOS Summary | pkts={stats.packets_received}, mode={rec.get('mode')}]\n"
        f"  IAQ Window : CO2 avg={avg_co2:.1f} ppm (peak={max_co2:.1f} ppm, alerts={stats.co2_alerts}) | "
        f"PM2.5 avg={avg_pm25:.1f} ug/m3 (peak={max_pm25:.1f} ug/m3, alerts={stats.pm25_alerts})\n"
        f"  Actuation  : HVAC={rec.get('fan_state')} | Alarm={rec.get('alarm')} | R1={r1_str}\n"
        f"  Integrity  : deadline_misses={rec.get('deadline_misses')} | "
        f"crc_errors={rec.get('crc_errors')} | auth_errors={rec.get('auth_errors')} | "
        f"replay_errors={rec.get('replay_errors')}"
    )


def query_optional_genai_summary(prompt_text: str, timeout_sec: float = 6.0) -> Optional[str]:
    """
    Optional off-path Gemini REST summary (FR-TEL-03 [COULD]).
    Reads GEMINI_API_KEY from environment only; never stores or logs secrets.
    """
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        return None

    url = (
        "https://generativelanguage.googleapis.com/v1beta/models/"
        f"gemini-2.5-flash:generateContent?key={api_key}"
    )
    body = json.dumps(
        {
            "contents": [
                {
                    "parts": [
                        {
                            "text": (
                                "You are an embedded QNX real-time IAQ diagnostics assistant. "
                                "In 2 concise sentences, summarize air quality safety, HVAC response, "
                                "and RTOS deadline/IPC integrity from this telemetry snapshot:\n"
                                + prompt_text
                            )
                        }
                    ]
                }
            ]
        }
    ).encode("utf-8")

    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            candidates = data.get("candidates", [])
            if candidates:
                parts = candidates[0].get("content", {}).get("parts", [])
                if parts and "text" in parts[0]:
                    return "[GenAI Off-Path Insight] " + parts[0]["text"].strip()
    except (urllib.error.URLError, TimeoutError, ValueError, KeyError):
        return None
    return None


class AsyncSummaryWorker(threading.Thread):
    """Background daemon thread so trend/GenAI analysis never blocks UDP socket recv."""

    def __init__(self, use_genai: bool) -> None:
        super().__init__(daemon=True)
        self.use_genai = use_genai
        self._queue: "queue.Queue[Optional[str]]" = queue.Queue(maxsize=8)

    def submit_snapshot(self, local_summary: str) -> None:
        try:
            self._queue.put_nowait(local_summary)
        except queue.Full:
            pass

    def stop(self) -> None:
        try:
            self._queue.put_nowait(None)
        except queue.Full:
            pass

    def run(self) -> None:
        while True:
            snapshot = self._queue.get()
            if snapshot is None:
                break
            print("\n" + snapshot, flush=True)
            if self.use_genai:
                insight = query_optional_genai_summary(snapshot)
                if insight:
                    print(insight, flush=True)


def format_stream_line(rec: Dict[str, Any], src_addr: str) -> str:
    """Format a single incoming UDP JSON telemetry packet as a clear one-line status row."""
    co2_flag = "!" if rec["co2"] > CO2_ALERT_PPM else " "
    pm_flag = "!" if rec["pm25"] > PM25_ALERT_UGM3 else " "
    wcrt_ms = rec["wcrt_us"] / 1000.0
    rt_tag = "MISS" if rec["wcrt_us"] > ACTUATOR_DEADLINE_US else "OK  "

    return (
        f"[#{rec['seq']:04d} | {rec['mode']:<14}] "
        f"CO2={rec['co2']:6.1f}ppm{co2_flag} "
        f"PM2.5={rec['pm25']:5.1f}ug/m3{pm_flag} "
        f"T={rec['temp']:4.1f}C RH={rec['hum']:4.1f}% | "
        f"FAN={rec['fan_state']:<13} ALM={rec['alarm']:<3} | "
        f"R1={rec['wcrt_us']:7.1f}us ({wcrt_ms:5.2f}ms {rt_tag}) | "
        f"miss={rec['deadline_misses']} crc={rec['crc_errors']} "
        f"auth={rec['auth_errors']} rpl={rec['replay_errors']} "
        f"<- {src_addr}"
    )


def run_self_test_sender(port: int) -> None:
    """Send 5 synthetic IF-02 telemetry datagrams to localhost for instant verification."""
    time.sleep(0.25)
    samples = [
        {
            "seq": 1,
            "ts_ns": 100_000_000,
            "co2": 465.0,
            "pm25": 12.4,
            "temp": 24.5,
            "hum": 52.0,
            "fan_state": "OFF",
            "alarm": "OFF",
            "mode": "QNX_RESOLUTION",
            "wcrt_us": 0.0,
            "deadline_misses": 0,
            "crc_errors": 0,
            "auth_errors": 0,
            "replay_errors": 0,
        },
        {
            "seq": 2,
            "ts_ns": 200_000_000,
            "co2": 520.0,
            "pm25": 14.0,
            "temp": 28.0,
            "hum": 74.5,
            "fan_state": "COMFORT_LOW",
            "alarm": "OFF",
            "mode": "QNX_RESOLUTION",
            "wcrt_us": 410.0,
            "deadline_misses": 0,
            "crc_errors": 0,
            "auth_errors": 0,
            "replay_errors": 0,
        },
        {
            "seq": 3,
            "ts_ns": 300_000_000,
            "co2": 1380.0,
            "pm25": 22.0,
            "temp": 26.0,
            "hum": 56.0,
            "fan_state": "EMERGENCY_MAX",
            "alarm": "ON",
            "mode": "QNX_RESOLUTION",
            "wcrt_us": 1820.5,
            "deadline_misses": 0,
            "crc_errors": 0,
            "auth_errors": 0,
            "replay_errors": 0,
        },
        {
            "seq": 4,
            "ts_ns": 400_000_000,
            "co2": 1425.0,
            "pm25": 39.2,
            "temp": 26.5,
            "hum": 57.0,
            "fan_state": "EMERGENCY_MAX",
            "alarm": "ON",
            "mode": "BASELINE",
            "wcrt_us": 22450.0,
            "deadline_misses": 1,
            "crc_errors": 3,
            "auth_errors": 1,
            "replay_errors": 1,
        },
    ]
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        for pkt in samples:
            sock.sendto(json.dumps(pkt).encode("utf-8"), ("127.0.0.1", port))
            time.sleep(0.08)


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Windows 11 UDP Telemetry Dashboard for QNX Smart IAQ SIL System"
    )
    parser.add_argument(
        "--host",
        default="0.0.0.0",
        help="Local IPv4 interface to bind (default: 0.0.0.0, covers 192.168.56.1)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=5555,
        help="UDP port to listen on (default: 5555)",
    )
    parser.add_argument(
        "--csv",
        default="logs/udp_telemetry.csv",
        help="Output CSV path for captured telemetry (default: logs/udp_telemetry.csv)",
    )
    parser.add_argument(
        "--summary-every",
        type=int,
        default=20,
        help="Print rolling trend summary every N packets (0 to disable periodic summary)",
    )
    parser.add_argument(
        "--genai",
        action="store_true",
        help="Enable optional off-path Gemini REST summary if GEMINI_API_KEY is set",
    )
    parser.add_argument(
        "--max-packets",
        type=int,
        default=0,
        help="Exit automatically after receiving N packets (0 = run until Ctrl+C)",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run built-in loopback UDP self-test (sends 4 synthetic IF-02 datagrams)",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    stats = TelemetryStats()

    csv_writer = None
    csv_file = None
    if args.csv:
        csv_path = Path(args.csv)
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        write_header = not csv_path.exists() or csv_path.stat().st_size == 0
        csv_file = csv_path.open("a", newline="", encoding="utf-8")
        csv_writer = csv.DictWriter(csv_file, fieldnames=CSV_COLUMNS)
        if write_header:
            csv_writer.writeheader()
            csv_file.flush()

    summary_worker = AsyncSummaryWorker(use_genai=args.genai)
    summary_worker.start()

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.settimeout(0.5)
    sock.bind((args.host, args.port))
    bound_port = sock.getsockname()[1]

    max_packets = args.max_packets
    if args.self_test:
        if max_packets == 0:
            max_packets = 4
        threading.Thread(
            target=run_self_test_sender, args=(bound_port,), daemon=True
        ).start()

    print("=" * 106)
    print(
        f" QNX Smart IAQ & Ventilation SIL — Windows 11 Host UDP Dashboard (Listening on {args.host}:{bound_port})"
    )
    print(
        f" Thresholds: CO2 > {CO2_ALERT_PPM:.0f} ppm | PM2.5 > {PM25_ALERT_UGM3:.0f} ug/m3 | "
        f"Hard RT Deadline D1 <= {ACTUATOR_DEADLINE_US / 1000.0:.1f} ms | CSV: {args.csv or 'disabled'}"
    )
    print("=" * 106, flush=True)

    try:
        while True:
            try:
                raw_bytes, addr = sock.recvfrom(4096)
            except socket.timeout:
                continue

            src_str = f"{addr[0]}:{addr[1]}"
            try:
                decoded = json.loads(raw_bytes.decode("utf-8", errors="replace"))
                if not isinstance(decoded, dict):
                    raise ValueError("JSON root must be an object")
                rec = normalize_packet(decoded)
            except (ValueError, TypeError) as exc:
                stats.malformed_packets += 1
                print(f"[WARN] Malformed UDP payload from {src_str}: {exc}", flush=True)
                continue

            stats.update(rec)
            print(format_stream_line(rec, src_str), flush=True)

            if csv_writer and csv_file:
                row = {"host_iso_time": datetime.now().isoformat(timespec="milliseconds"), "src_addr": src_str}
                row.update(rec)
                csv_writer.writerow(row)
                csv_file.flush()

            if args.summary_every > 0 and (stats.packets_received % args.summary_every == 0):
                summary_worker.submit_snapshot(build_local_trend_summary(stats))

            if max_packets > 0 and stats.packets_received >= max_packets:
                break

    except KeyboardInterrupt:
        print("\n[INFO] Ctrl+C received — shutting down UDP dashboard cleanly...")
    finally:
        sock.close()
        summary_worker.stop()
        if csv_file:
            csv_file.close()
        print("\n" + build_local_trend_summary(stats), flush=True)

    return 0


if __name__ == "__main__":
    sys.exit(main())
