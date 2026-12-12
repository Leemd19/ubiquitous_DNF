SMART INDOOR AIR QUALITY (IAQ) AND VENTILATION SYSTEM
QNX SIL Implementation - Build, Execution and Testing

Repository: https://github.com/Leemd19/ubiquitous_DNF

1. SOFTWARE AND TARGET

Target OS: QNX Neutrino 8.0, x86_64 (VirtualBox target).
Build tools: QNX Software Development Platform (SDP) 8.0, qcc and make.
Windows host: Python 3 for host/udp_dashboard.py.
The dashboard uses Python standard-library modules.

The three QNX executables are:
  sensor_node          - sensor production, filtering, local control and drain
  ipc_security_broker  - QNX IPC, packet validation and telemetry storage
  telemetry_client     - telemetry retrieval, UDP forwarding and fault injection

The C executables run on QNX. The Python dashboard runs on Windows.

2. BUILD

Extract the submitted source archive and open Windows Command Prompt (cmd.exe)
or a QNX SDP development shell. In Command Prompt, load the environment:

  call "%USERPROFILE%\qnx800\qnxsdp-env.bat"

If QNX SDP is installed elsewhere, replace the path above.
Change to the repository root, which contains the Makefile:

  cd /d "<path-to-ubiquitous_DNF>"
  make all

The Makefile selects qcc -Vgcc_ntox86_64 and generates:

  bin/sensor_node
  bin/ipc_security_broker
  bin/telemetry_client

Use a make environment that supports the Makefile's mkdir -p command.

3. DEPLOY AND CHECK NETWORK ADDRESSES

Use the QNX IDE/target file-transfer tools to copy all three executables from
bin/ into the same directory on the QNX target, for example:

  /tmp/ubiquitous_DNF

In a QNX terminal:

  cd /tmp/ubiquitous_DNF
  chmod +x sensor_node ipc_security_broker telemetry_client
  mkdir -p logs traces

Check Windows addresses using ipconfig and the QNX address using ifconfig.
Select addresses on the same reachable VirtualBox network.

Example addresses from the development environment:
  Windows host-only adapter: 192.168.89.1
  QNX target:                192.168.89.3 (verify before use)
  Dashboard UDP port:        5555

IMPORTANT: --udp-host must be the Windows dashboard receiver's IP address.
Replace 192.168.89.1 in the commands below if your host address differs.
The QNX target IP is used for deployment/target connections, not --udp-host.
If Windows Firewall blocks reception, allow the Python receiver on the
selected network and UDP port. Keep the firewall enabled.

4. START THE WINDOWS DASHBOARD

Open a Windows terminal at the repository root:

  python host/udp_dashboard.py --port 5555 --csv logs/udp_telemetry.csv

Keep this terminal open. The CSV is written on Windows, relative to the
directory from which the command was started. Use the same UDP port in the
QNX telemetry client.

5. START THE THREE QNX PROGRAMS

Start the dashboard first, then start the QNX programs in this order:
ipc_security_broker -> sensor_node -> telemetry_client.

Use three QNX terminals, each in the deployed executable directory.

Terminal 1 - start the broker:

  ./ipc_security_broker --mode=resolution

Terminal 2 - start the live sensor/control process:

  ./sensor_node --mode=resolution --test=live --duration=60

Terminal 3 - start the UDP telemetry client:

  ./telemetry_client --mode=resolution --udp-host=192.168.89.1 --udp-port=5555

The live sensor run stops after 60 seconds. Adjust --duration as needed.
Use Ctrl+C in the remaining QNX terminals and the Windows dashboard terminal
to stop those programs. A stopped sensor does not automatically stop them.

6. TEST COMMANDS

Stop the integrated run before running separate tests. Archive existing CSV
evidence before reusing an output filename. Paths below are relative to the
current QNX working directory unless stated otherwise.

A. Priority inversion: baseline and priority-inheritance resolution
These standalone sensor_node tests do not require the broker or dashboard.

  ./sensor_node --mode=baseline --test=pi --cycles=10 --csv=logs/tc01_pi_baseline.csv

  ./sensor_node --mode=resolution --test=pi --cycles=50 --csv=logs/tc02_pi_resolution.csv

Compare the recorded actuator response times and deadline results against
the 10 ms deadline. Use these target-generated timing files for PI analysis.

B. Shared-buffer race preview

  ./sensor_node --mode=baseline --test=race --count=200

  ./sensor_node --mode=resolution --test=race --count=200

C. Broker CRC fault injection (Scenario 2)
Run each mode as a separate batch. Stop the previous broker and start a fresh
one before the next batch so validation counters and sequence state reset.
Keep the live sensor process and ordinary telemetry client stopped.

Baseline, QNX terminal 1:
  ./ipc_security_broker --mode=baseline

Baseline, QNX terminal 2:
  ./telemetry_client --mode=baseline --inject=race --count=200 --udp-host=192.168.89.1 --udp-port=5555

Resolution, QNX terminal 1 (after stopping the baseline broker):
  ./ipc_security_broker --mode=resolution

Resolution, QNX terminal 2:
  ./telemetry_client --mode=resolution --inject=race --count=200 --udp-host=192.168.89.1 --udp-port=5555

For host CSV capture, run the Windows dashboard during each batch with a
different --csv filename, for example logs/new_scenario2_baseline_udp.csv
and logs/new_scenario2_resolution_udp.csv. Restart it between batches.

The client's race injection deliberately corrupts selected baseline packets
after CRC generation; it is a repeatable CRC-rejection demonstration. The
sensor_node race preview in test B is a separate shared-buffer test.
Host telemetry CSVs contain fetched records and cumulative counters, not
necessarily every submitted packet. Preserve terminal results as well.

D. Additional tests

Standalone watchdog test:
  ./sensor_node --test=watchdog

Standalone local autonomy test:
  ./sensor_node --test=autonomy

Security validation test (requires a fresh running broker):
  ./ipc_security_broker --mode=resolution

In another QNX terminal:
  ./telemetry_client --mode=resolution --inject=security --udp-host=192.168.89.1 --udp-port=5555

7. OUTPUT FILES

QNX logs/*.csv files remain on the target until copied back to Windows.
Dashboard CSV files are created under the Windows working directory.
