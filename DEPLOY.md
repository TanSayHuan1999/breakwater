# Deploying breakwater on vps-1 — WITHOUT a rebuild

breakwater becomes a tenant on vps-1 (Hetzner CX23, 5.222.0.70) at
https://breakwater.eveningstack.com → 127.0.0.1:8087.

**Do NOT redeploy the cloud-init bootstrap for this.** A rebuild
wipes every tenant's database and deletes `/srv/doclens/env` (the
Gemini key, which exists nowhere else). This runbook adds the tenant
surgically over SSH instead: the other apps, their data, and the
doclens key are untouched throughout.

Everything runs from Say Huan's Mac over SSH (the `deploy` user has
NOPASSWD sudo and docker access).

## Steps reserved for Say Huan

1. **Porkbun**: add A record `breakwater` → `5.222.0.70`, TTL 600
   (same as the existing subdomains). Until DNS resolves, Caddy
   cannot issue the certificate; everything else can be deployed
   first and the site goes live the moment the record propagates.

## Runbook (SSH session from the Mac)

```bash
ssh -i ~/Downloads/vps-deploy-key deploy@5.222.0.70

# 1. Clone the stack (public repo, anonymous clone is fine).
#    /srv is root-owned on this box: create + chown first.
sudo mkdir -p /srv/breakwater
sudo chown deploy:deploy /srv/breakwater
git clone https://github.com/TanSayHuan1999/breakwater.git /srv/breakwater
cd /srv/breakwater

# 2. Secret: one random DB password in .env. Compose interpolation
#    feeds it to BOTH the db container (POSTGRES_PASSWORD) and the
#    app (DATABASE_URL) — see docker-compose.yml. There are no app
#    secrets; the optional "env" file is only for overrides such as
#    BASELINE and is not needed in production.
printf 'DB_PASSWORD=%s\n' "$(openssl rand -hex 24)" > .env
chmod 600 .env

# 3. Bring the stack up (db + app on 127.0.0.1:8087 only).
#    Production nodes are the base file's defaults:
#    NODES=node-a:500,node-b:500.
docker compose -f docker-compose.yml -f docker-compose.server.yml up -d --build
curl -s localhost:8087/healthz    # {"ok":true}
curl -s localhost:8087/stats      # mode=hardened, node-a/node-b at 500

# 4. Route the subdomain (Caddy issues the certificate automatically
#    once DNS resolves)
printf '\nbreakwater.eveningstack.com {\n    reverse_proxy 127.0.0.1:8087\n}\n' > /tmp/bw-block.txt
sudo sh -c 'cat /tmp/bw-block.txt >> /etc/caddy/Caddyfile'
sudo caddy validate --config /etc/caddy/Caddyfile
sudo systemctl reload caddy

# 5. Verify from the outside (after DNS propagates)
curl -s https://breakwater.eveningstack.com/healthz
curl -s -X POST https://breakwater.eveningstack.com/sessions \
  -H 'Content-Type: application/json' \
  -d '{"node_id":"node-a","client_id":"smoke-1"}'
curl -s https://breakwater.eveningstack.com/stats
```

## Rollback

```bash
cd /srv/breakwater
docker compose -f docker-compose.yml -f docker-compose.server.yml down
# remove the breakwater block from /etc/caddy/Caddyfile, then
sudo systemctl reload caddy
```

Removing the tenant touches nothing else on the box.

## Notes

- Updates after deploy: `cd /srv/breakwater && git pull && docker
  compose -f docker-compose.yml -f docker-compose.server.yml up -d
  --build` — the DB volume and `.env` persist.
- Never set `BASELINE=1` in production: baseline mode exists to be
  measured against, and it over-admits by design (see README).
- Node capacities are config, seeded from `NODES` at startup;
  `used` is state and is never reset by a restart.
