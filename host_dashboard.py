#!/usr/bin/env python3
"""Host-side dashboard / GenAI stub. Receives JSON telemetry from the QNX VM over UDP.
The VM reaches the host at 10.0.2.2 (QEMU user networking)."""
import json
import socket

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind(("0.0.0.0", 9000))
print("Listening on UDP 9000 ...")
while True:
    data, addr = sock.recvfrom(2048)
    try:
        r = json.loads(data)
    except ValueError:
        continue
    flag = "IRRIGATE" if r["irrigate"] else "ok"
    print(f"seq={r['seq']:>5} src={r['src']} moisture={r['moisture']:>5.1f}% "
          f"temp={r['temp_c']:.1f}C npk={r['npk']:.2f} -> {flag}")
    # GenAI offloader not used here, dashboard just show data