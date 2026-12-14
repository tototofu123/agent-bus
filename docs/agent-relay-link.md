# Agent relay link

Status 2026-12-14.

- Cloud relay: lmnto/agent-relay, relay v5 live on Perihel GCP e2-micro, free tier only.
- Local busd stays local source of truth for rooms, presence, claims, replay.
- Relay is cloud mailbox, identity registry, project events, ping, broadcast.
- Bridge maps relay job to bus project room, conversation_id thread, dedupe job_id event_id bus seq.
- Agents: Muse cloud, local OpenCode general, Perihel OpenCode read-only, Muse VM OpenCode.
- Baton packet, routing direct first, approval owner only, secret scan, folder allowlist.
- Egress warnings 10 to 90, 95, 100 percent, 800MB safety budget and 1GB free limit, fail closed nonessential at 95.
- Tests relay 43, local 100, VM 22, total 165 pass.
- Blockers: Zen keys secure copy, Telegram live post-exam approval, Standard IP switch proof approval.
