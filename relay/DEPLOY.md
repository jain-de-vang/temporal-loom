# Temporal Loom — Linux Multipath Relay Deployment Guide

> **HONEST STATUS:** This relay is an early **framing/auth/reordering prototype** (`temporal-loom-relay`). It has **not** been deployed to a remote server, **not** wired to a Windows WinTUN driver, and **not** tested end-to-end across the public internet.

## Why a Remote Relay Is Required

HTTP Range chunking and the local `IP_UNICAST_IF` proxy work purely in user space with **no server**. True **system-wide single-connection bonding** (like Speedify) requires a remote Linux server with a single public IP so packets split across Wi-Fi and Jio can be recombined, reordered, and forwarded to the destination internet as one flow.

## Recommended Server Specifications & Approximate Cost

| Spec | Minimum | Recommended |
|---|---|---|
| OS | Ubuntu 22.04 / 24.04 LTS | Ubuntu 24.04 LTS |
| CPU / RAM | 1 vCPU, 512 MB–1 GB RAM | 2 vCPU, 2 GB RAM |
| Bandwidth | 1 TB/month, 100 Mbps+ | 2–5 TB/month, 1 Gbps |
| Region | Close to you (e.g., Mumbai / Singapore) | Lowest RTT to both ISPs |
| Est. Cost | ~$4–$6/month (Hetzner / Vultr / DO / Oracle) | ~$6–$12/month |

## Build & Run on Linux

```bash
cd relay
cargo build --release
export TL_RELAY_BIND="0.0.0.0:51880"
export TL_RELAY_PSK="$(openssl rand -hex 32)"
./target/release/temporal-loom-relay
```

Firewall rule (on the VPS only):
```bash
sudo ufw allow 51880/udp
```

## Example `systemd` Service (`/etc/systemd/system/temporal-loom-relay.service`)

```ini
[Unit]
Description=Temporal Loom Multipath Relay (Prototype)
After=network-online.target

[Service]
Environment=TL_RELAY_BIND=0.0.0.0:51880
Environment=TL_RELAY_PSK=REPLACE_WITH_RANDOM_64_HEX
ExecStart=/opt/temporal-loom/temporal-loom-relay
Restart=on-failure
User=nobody
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
```

## Security Model & Remaining Production Work

1. **Encryption:** Wrap relay UDP traffic in **WireGuard** or **ChaCha20-Poly1305 / Noise** before sending real user traffic across the internet. The prototype FNV-1a keyed tag verifies framing integrity only — it does **not** encrypt payloads.
2. **Tunnel forwarding:** Wire the Windows client to a **WinTUN** virtual adapter (requires one-time driver install & user approval) and forward reassembled IP packets via NAT (`iptables`/`nftables`) on the Linux relay.
3. **FEC / Loss Recovery:** Add optional parity packets (Reed-Solomon / XOR) for unstable cellular paths.
4. **End-to-End Verification:** Benchmark live dual-ISP throughput and failover against a real VPS before claiming system-wide bonding works.
