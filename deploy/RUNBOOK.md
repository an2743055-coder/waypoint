# Deploying the live demo

The live demo is one page: a visitor starts a run of 8 steps, kills the worker
process that is running it, and watches another worker finish it. At the end
the page checks the database: every step recorded once, every side effect
done. It is the `waypoint demo` command; it starts and supervises two worker
processes itself.

There are two ways to host it. Both cost nothing.

| | Render free web service | Oracle Cloud free VM |
|---|---|---|
| Account | the Render account that already hosts yeager.in | a new Oracle Cloud account (card needed for verification) |
| Files | `render.yaml`, `deploy/render/` | `deploy/compose.yml`, `deploy/Caddyfile` |
| Database | PostgreSQL inside the same container, emptied on every restart | PostgreSQL in its own container, kept on a volume |
| Always on | no: sleeps after 15 minutes without visitors; the next visit waits about a minute | yes |
| HTTPS | automatic (`*.onrender.com` or your own domain) | automatic, by Caddy, once a domain points at the VM |
| Setup time | about 10 minutes | about 45 minutes |

Render is the quicker start; the Oracle VM is the better demo once it exists
(no one-minute wait for the first visitor).

Both are small. Measured with Docker on a laptop on 2026-12-05, after a run
with a kill: the demo container (the demo and its two workers) used 14 MiB of
memory, PostgreSQL 60 MiB and Caddy 12 MiB. The all-in-one image for Render,
limited to 512 MB and 0.1 CPU like Render's free plan, was healthy 13 seconds
after starting, used 58 MiB, and passed the self-test.

Whichever you use, check it from your laptop when it is up. This runs the
same test as CI: it starts a run, kills its worker during step 3 and checks
the result.

```sh
waypoint demo -check https://<demo-address>
# or, from a clone of the repository:
go run ./cmd/waypoint demo -check https://<demo-address>
```

---

## Option A: Render (no new account)

Limits of the free plan, from [Render's docs](https://render.com/docs/free):
512 MB of memory and 0.1 CPU; the service sleeps after 15 minutes without
traffic and takes about a minute to wake; 750 free instance hours per
workspace per month (one service awake all month uses at most 744); the
filesystem is lost on every restart. Render's free PostgreSQL expires after
30 days, which is why the database runs inside the demo's own container.

1. Sign in at <https://dashboard.render.com>.
2. **New > Blueprint**, then pick the `an2743055-coder/waypoint` repository
   (if it is not listed, let Render read it under *Configure account*).
   Render reads `render.yaml` and proposes one free web service,
   `waypoint-demo`. Apply it.

   Without a Blueprint, the same by hand: **New > Web Service**, the
   repository, language **Docker**, Dockerfile path
   `./deploy/render/Dockerfile`, instance type **Free**, health check path
   `/healthz`.
3. Wait for the first build (a few minutes). The service's address is shown
   at the top of its page, such as `https://waypoint-demo.onrender.com`.
4. Run the check above against that address.
5. Optional, a nicer address: in the service's **Settings > Custom Domains**,
   add `waypoint.yeager.in`. At the DNS provider of yeager.in, add the record
   Render asks for (a CNAME from `waypoint` to the service's `onrender.com`
   host). Render issues the certificate once the record is live.

Updating: `autoDeploy` is off, so a merge to `main` does not redeploy by
itself. Use **Manual Deploy > Deploy latest commit** on the service's page.

## Option B: Oracle Cloud free VM

Oracle's Always Free compute changes over time; check the
[current limits](https://docs.oracle.com/iaas/Content/FreeTier/resourceref.htm)
before you create anything. Reports from 2026 say the free Ampere (Arm)
allowance was cut from 4 to 2 OCPUs and from 24 to 12 GB of memory. The demo
needs far less than either: 1 OCPU and 1 GB of memory is plenty.

Oracle also documents that it can reclaim Always Free instances that stay
idle for a week, judged by CPU, network and memory use. A demo with few
visitors may look idle. Read Oracle's current rules on this before relying
on the VM.

### 1. Create the VM (you)

1. Create an Oracle Cloud Free Tier account at <https://www.oracle.com/cloud/free/>.
   Pick a home region near your visitors; Always Free resources exist only in
   the home region.
2. **Compute > Instances > Create instance**:
   - Image: **Ubuntu 24.04**.
   - Shape: **VM.Standard.A1.Flex** (Ampere) with 1 OCPU and 6 GB, or
     **VM.Standard.E2.1.Micro** (AMD, 1 GB). Both are marked *Always Free
     eligible*; pick one that is.
   - Networking: a public subnet, with a public IPv4 address.
   - SSH keys: upload your public key.
3. Open the web ports in two places:
   - In the instance's subnet, **Security List > Add Ingress Rules**: source
     `0.0.0.0/0`, TCP, destination ports `80` and `443` (one rule each).
   - On the VM itself, because Oracle's Ubuntu images also block them with
     iptables:

     ```sh
     sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 80 -j ACCEPT
     sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 443 -j ACCEPT
     sudo netfilter-persistent save
     ```

### 2. Point a name at it (you)

At the DNS provider of yeager.in, add an **A record**: `waypoint` pointing
to the VM's public IP. Check with `nslookup waypoint.yeager.in` before going
on: Caddy needs it to get a certificate.

No domain yet? Use `DOMAIN=:80` below and open `http://<VM IP>`; the page works
the same over plain HTTP.

### 3. Install and start

```sh
ssh ubuntu@<VM IP>
sudo apt-get update && sudo apt-get install -y docker.io docker-compose-v2 git
sudo systemctl enable --now docker

git clone https://github.com/an2743055-coder/waypoint.git
cd waypoint && git checkout v0.1.0
cd deploy
cp .env.example .env
nano .env        # DOMAIN=waypoint.yeager.in and POSTGRES_PASSWORD=<openssl rand -hex 24>
sudo docker compose up -d --build
sudo docker compose ps          # postgres and demo should say "healthy"
```

The build compiles the Go code on the VM, so it works on Arm and AMD alike.
`restart: unless-stopped` and the enabled Docker service bring everything back
after a reboot.

### 4. Check it

```sh
curl https://waypoint.yeager.in/healthz      # ok
waypoint demo -check https://waypoint.yeager.in
```

### Day-to-day

| Task | Command (in `deploy/`) |
|---|---|
| Logs | `sudo docker compose logs -f demo` |
| Update to a new tag | `git fetch --tags && git checkout v0.x.y && sudo docker compose up -d --build` |
| Restart | `sudo docker compose restart demo` |
| Stop (keeps data) | `sudo docker compose down` |
| Stop and delete data | `sudo docker compose down -v` |

---

## How the demo protects itself

It is a public page with a button that kills processes, so:

- The kill button only kills the demo's own worker processes, and only the
  one that holds the lease on that run's current step.
- It never kills the last live worker, so runs keep moving. A killed worker
  restarts after 10 seconds (`-restart-after`).
- At most 20 runs may be in progress at once (`-max-running`), and new runs
  start at most about three per second.
- Live demo runs are deleted an hour after their last change (`-keep`); runs
  started from the CLI are not touched.
- The page loads nothing from other sites, and every value it shows is set as
  text, never as HTML.
- There are no accounts and nothing to log in to. The database is reachable
  only from inside the container network.
