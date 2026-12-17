# Stage 4 notes — deploy, CI, close-out (2026-12-15)

- Deployed to vps-1 as a tenant via the DEPLOY.md no-rebuild route
  (Mac SSH): clone to /srv/breakwater, random DB_PASSWORD in .env,
  compose up on 127.0.0.1:8087, Caddy block appended + validated +
  reloaded. On-box verification: healthz {"ok":true}, /stats
  mode=hardened with node-a/node-b at capacity 500.
- DNS: Say Huan added the Porkbun A record breakwater -> 5.222.0.70
  (TTL 600, screenshot-confirmed 20:19 SGT; DoH-verified). One Caddy
  reload cleared the ACME backoff; journal: "certificate obtained
  successfully" (Let's Encrypt) 20:19 SGT.
- Public verification: GET https://breakwater.eveningstack.com/healthz
  {"ok":true}; public smoke POST /sessions -> 201 on node-a, /stats
  showed used=1, DELETE -> 204. (The text fetcher got a 403 from its
  own egress; verified instead through a second network path.)
- CI activated via the GitHub web UI (token lacks workflow scope):
  .github/workflows/ci.yml created (commit 6d5bae4), the pending copy
  deleted (2823cdb). Run #1 success (1m56s), run #2 success (47s).
  One browser tab wedged on a raw.githubusercontent.com page during
  the first attempt — same failure class as the modelgate embed; the
  retry avoided raw URLs entirely.
- Project complete: live site, green CI, measured README + postmortem
  sections, verified USAGE guide. No demo video (the reproducible
  load harness is the demo; a video can be made if Say Huan wants
  one). Pins are full (6/6) — the pin question is his call.

## Addendum (2026-12-17): demo video + pin

- Pin: Say Huan chose breakwater for the profile, swapping out
  acquisitions (applied + verified 2026-12-15). Pins now: settle,
  slotwise, pg-lens-mcp, relayhook, modelgate, breakwater.
- Demo video made at his request: v1 filmed runs (baseline herd
  admitted 799 into the 300-slot node; hardened exactly 300; DB
  killed 11.8s mid-herd, counter consistent), v2 swapped the music
  bed for a much softer synthesized pad (~11 dB quieter, measured),
  v3 rewrote the title card in plain words. v3 embedded in the
  README "## Demo" section via git on 2026-12-17.
