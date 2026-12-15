# Guide: run it, deploy it, try everything yourself

Commands are shown for **PowerShell** on Windows. In Git Bash / Linux / macOS
they are the same, except where noted. Run everything from this folder (the one
with `docker-compose.yml`).

> In PowerShell, `curl` is not real curl. Always type **`curl.exe`**.

### Read this first: three differences from the assignment text

1. **Every `/api/v1` request needs a key.** The Docker deployment turns
   authentication on, so a request without a key answers
   `401 {"error": "Missing or wrong API key: send 'Authorization: Bearer <your key>'"}`.
   Send one of these development keys (set in `docker-compose.yml`):

   | Key | Who | Use it for |
   |---|---|---|
   | `client1-dev-key` | client `client1` | uploads, downloads, metadata, list, delete |
   | `client2-dev-key` | client `client2` | a second, separate client |
   | `admin-dev-key` | `admin` | everything, plus the operator endpoints: `/nodes`, `/replication`, `/repair`, `/cleanup`, `/cache`, `/internal/workers/<id>/chunks` (403 with a client key) |

   ```powershell
   curl.exe -H "Authorization: Bearer client1-dev-key" http://127.0.0.1:5000/api/v1/objects   # curl
   $env:API_KEY = "client1-dev-key"                                                          # client.py
   ```

   `demo.py`, the dashboards (`--key`) and the client containers (`client1`,
   `client2`) already use these keys. Each client sees only its own objects:
   an object uploaded with one key answers **404** to another client's key.
   The admin key sees everything.

2. **The worker containers are named `object-store-worker-N`.** Where the
   assignment says `docker stop worker2`, type
   **`docker stop object-store-worker-2`** (and `docker start object-store-worker-2`).
   Inside the API the workers are still called `worker1` .. `worker4`;
   container `object-store-worker-2` is worker `worker2`. `docker compose ps`
   lists the names.

3. **Each worker stores at most 5 MB by default** (`WORKER_CAPACITY`). With
   4 workers and 2 copies of every chunk that is about 10 MB of files in total;
   beyond that an upload answers 503 "Not enough storage". For bigger files,
   start with `$env:WORKER_CAPACITY=200000000; docker compose up -d` (200 MB per worker).

---

## 0. What you need

| For | Install |
|---|---|
| the system | Docker Desktop (running), with `docker compose` |
| the demo script and the client on this machine | Python 3.11+ and `pip install -r requirements.txt` |
| the tests | `pip install -r requirements-dev.txt` |

Get the code and go into its folder (every command below runs from there):

```powershell
git clone https://github.com/prakrititz/Distributed_Cloud_system
cd Distributed_Cloud_system
pip install -r requirements.txt
```

---

## 1. Start the system

```powershell
docker compose up --build -d
```

That builds the images (the first time takes a minute) and starts:

```
object-store-controller-1     the API, http://127.0.0.1:5000/api/v1
object-store-worker-1 .. -4   the workers (not reachable from outside, only through the controller)
```

| Container (for `docker stop`, `docker start`, `docker exec`, `docker logs`) | Worker id (in the API and the metadata) |
|---|---|
| `object-store-worker-1` | `worker1` |
| `object-store-worker-2` | `worker2` |
| `object-store-worker-3` | `worker3` |
| `object-store-worker-4` | `worker4` |

Check that it is up:

```powershell
docker compose ps                                  # all "healthy" after a few seconds
curl.exe -H "Authorization: Bearer admin-dev-key" http://127.0.0.1:5000/api/v1/nodes   # worker1..worker4, "alive": true
docker compose logs controller                     # "worker workerN registered at ..."
```

What happened behind the scenes:

```
1. Docker starts 1 controller + 4 copies of the worker image on the network "store"
2. each worker asks Docker's DNS "what is my name?" -> object-store-worker-2 -> id worker2
3. each worker: POST http://controller:5000/internal/workers/register   (id + address)
4. each worker: POST .../internal/workers/heartbeat every 2 s           (alive + free space)
5. the controller loads its saved metadata (/meta/metadata.db, a SQLite database) if there is any
```

---

## 2. Use it

### The web page

Open **http://127.0.0.1:8000** and sign in with `client1-dev-key`, `client2-dev-key`
or `admin-dev-key`, or register for a key of your own (shown once: save it).

- **Files**: upload (with custom `key=value` metadata and a progress bar),
  download, delete, and a file's details: its checksum, every chunk and the two
  workers each copy is on, its custom metadata (add, change, remove), and whom
  it is shared with.
- **Activity**: what you uploaded, downloaded, changed and shared.
- **Cluster** (admins): every worker alive or down, its space, chunks, version
  and last heartbeat (refreshed every 3 s); chunks healthy, under-replicated and
  unavailable; automatic repair; *Repair now* and *Clean up orphans*.
- The footer shows which build of the page and of the controller run, so after
  a deployment a refresh shows the new version.

The page is static (`web/static`), served by nginx (`Dockerfile.web`), which
also passes `/api` through to the controller with uploads and downloads
streamed. Server data is only ever shown as text, never as HTML, and a
Content-Security-Policy lets no other script run. `WEB_PORT` changes the port.

### a) The client on this machine

```powershell
$env:API_KEY = "client1-dev-key"                   # the compose file turns authentication on:
                                                   # act as client1 (keys: docker-compose.yml)
# ...or get a key of your own instead (saved for you, used from then on):
#   Remove-Item Env:API_KEY; python client.py register myname
python client.py                                   # the menu
python client.py upload files\hello.txt "owner=me,course=cloud"
python client.py list
python client.py info <object_id>
python client.py download <object_id>              # saved under its own name in this folder
python client.py update <object_id> "status=final,owner=null"
python client.py delete <object_id>
```

### b) The dashboards (in the terminal)

```powershell
pip install -r dashboard/requirements.txt          # once: textual + requests
python -m dashboard --key admin-dev-key            # ADMIN: workers, chunks, copies, heartbeats, repair
python -m dashboard --key client1-dev-key          # CLIENT client1: its own files, shared files, its history
python -m dashboard                                # no key yet: the sign-in portal
```

In the portal, type a key, or type a name under **I am new: register** and
press Enter. The controller creates your key and the portal shows it **once**.
It is saved to `~\.objectstore\credentials.json`, the same file
`python client.py register` uses, and your client dashboard opens. Next time,
`python -m dashboard` goes straight to it. `python -m dashboard --sign-in`
opens the portal again (to switch clients), and `--sign-out` forgets the saved
key.

In the client dashboard: `u` upload, `g` download, `d` delete, `m` metadata,
`s` share, `a` account (your key: `v` shows it, `c` copies it), `:` commands,
`!` a shell command, `?` help. Try it as two clients: share a file from one
(`:share client2`) and it appears under **Shared with me** for the other.

### c) The client containers (several clients)

`client1` and `client2` are two separate clients (each has its own `CLIENT_ID`).
They see this folder's `files\` as `/files`, and save downloads to
`downloads\client1\` and `downloads\client2\` on this machine.

```powershell
docker compose run --rm client1 upload /files/hello.txt
docker compose run --rm client2 upload /files/hello.txt    # same path, other client: allowed, a separate object
docker compose run --rm client1 upload /files/hello.txt    # same client, same path again: refused (409)
docker compose run --rm client1 list
docker compose run --rm client2 download <object_id>       # -> downloads\client2\hello.txt
docker compose run --rm client1                            # the menu, inside the container
```

Put your own files into `files\` to upload them from the containers. The first
`run` builds the client image.

To see two clients at **the same moment**, run the two uploads in two
terminals at once, or:

```powershell
Start-Job { docker compose -f $using:PWD\docker-compose.yml run --rm -T client1 upload /files/hello.txt }
Start-Job { docker compose -f $using:PWD\docker-compose.yml run --rm -T client2 upload /files/hello.txt }
Get-Job | Receive-Job -Wait
```

### d) Plain HTTP (curl)

```powershell
$h = "Authorization: Bearer client1-dev-key"     # act as client1 (keys: docker-compose.yml)
curl.exe -H $h -F "file=@files/hello.txt" -F 'metadata={"owner":"me"}' http://127.0.0.1:5000/api/v1/objects
curl.exe -H $h http://127.0.0.1:5000/api/v1/objects
curl.exe -H $h http://127.0.0.1:5000/api/v1/objects/<object_id> -o copy.txt        # the original bytes
curl.exe -H $h http://127.0.0.1:5000/api/v1/objects/<object_id>/metadata
curl.exe -H $h -X PATCH -H "Content-Type: application/json" -d '{"status":"final"}' http://127.0.0.1:5000/api/v1/objects/<object_id>/metadata
curl.exe -H $h -X DELETE http://127.0.0.1:5000/api/v1/objects/<object_id>
```

JSON on the command line: Windows PowerShell 5 drops the inner `"` when it
calls `curl.exe`, so there write each `"` as `\"`
(`'metadata={\"owner\":\"me\"}'`, `-d '{\"status\":\"final\"}'`), or use the
client for metadata. Git Bash, Linux and PowerShell 7 take them as shown.
A browser works for every GET, for example http://127.0.0.1:5000/api/v1/replication.

---

## 3. The demonstrations (spec section 10)

### All at once

```powershell
python demo.py              # all eight, prints what to look at
python demo.py --pause      # waits for Enter after each one: use this to present
python demo.py failure      # only one (names: python demo.py --list)
```

The failure demo waits for automatic repair (30 s after the worker stops). Start
with `$env:AUTO_REPAIR_GRACE=15; docker compose up -d` for a shorter wait.

The demos read every chunk from the workers (`Cache-Control: no-cache`), so
the controller's chunk cache never hides a stopped worker or a damaged copy.
The `cache` demo shows the cache itself: the same file downloaded twice,
first `X-Cache: MISS`, then `HIT`, with the time of each. By hand:

```powershell
$h = "Authorization: Bearer admin-dev-key"
curl.exe -s -D - -o NUL -H $h http://127.0.0.1:5000/api/v1/objects/<object_id> | Select-String X-Cache   # MISS, then HIT
curl.exe -s -D - -o NUL -H $h -H "Cache-Control: no-cache" http://127.0.0.1:5000/api/v1/objects/<object_id> | Select-String X-Cache   # BYPASS
curl.exe -H $h http://127.0.0.1:5000/api/v1/cache                    # hits, misses, memory used
```

### By hand, step by step

The `python client.py` commands below act as client1, so set its key first
(once per terminal). The `<object_id>` is the one printed by your own upload:
an object of another client answers 404.

```powershell
$env:API_KEY = "client1-dev-key"
```

**Storage + chunking + replication:** upload something larger than 1 MB.

```powershell
python -c "import os; open('files/big.bin','wb').write(os.urandom(3500000))"   # a 3.5 MB file of random bytes
python client.py upload files\big.bin
python client.py info <object_id>                    # 4 chunks, each "replicas": two different workers
python client.py download <object_id> big-copy.bin
(Get-FileHash files\big.bin).Hash -eq (Get-FileHash big-copy.bin).Hash    # True
```

**Metadata:** `upload ... "k=v"`, `info`, `update ... "k=new,old=null"`, `info`
again. `checksum` and the data stay the same, `modified_at` changes.

**Worker failure:** the assignment's `docker stop worker2` is
`docker stop object-store-worker-2` here (see the table in section 1).

```powershell
$a = "Authorization: Bearer admin-dev-key"       # these are admin endpoints
curl.exe -H $a http://127.0.0.1:5000/api/v1/replication    # BEFORE: everything healthy
docker stop object-store-worker-2
curl.exe -H $a http://127.0.0.1:5000/api/v1/nodes          # after ~6 s: worker2 "alive": false
curl.exe -H $a http://127.0.0.1:5000/api/v1/replication    # DURING: chunks on worker2 are under_replicated
python client.py download <object_id> during.bin     # still works (the other copy is used)
# wait 30 s: automatic repair copies those chunks to the other workers
curl.exe -H $a http://127.0.0.1:5000/api/v1/replication    # healthy again; "auto_repair.last" says what it did
docker start object-store-worker-2                   # it registers again; its old chunks are still on its volume
curl.exe -H $a http://127.0.0.1:5000/internal/workers/worker2/chunks   # those old copies are now "orphans"
curl.exe -H $a -X POST "http://127.0.0.1:5000/api/v1/cleanup?min_age=0"  # removes them
```

Don't want to wait? `curl.exe -H $a -X POST http://127.0.0.1:5000/api/v1/repair`
repairs at once. Restart the worker within 30 s and nothing is copied at all.

**Data integrity:** damage one stored copy on purpose.

```powershell
python client.py info <object_id>                    # pick a chunk_id and one worker holding it, e.g. worker3
docker exec object-store-worker-3 ls /data/worker3   # the chunk files
docker exec object-store-worker-3 python -c "f=open('/data/worker3/<chunk_id>','r+b'); f.seek(10); f.write(b'XX'); f.close()"
$a = "Authorization: Bearer admin-dev-key"
curl.exe -H $a http://127.0.0.1:5000/api/v1/replication    # that copy: "state": "corrupt"
python client.py download <object_id> check.bin     # still correct: the damaged copy is skipped
curl.exe -H $a -X POST http://127.0.0.1:5000/api/v1/repair # the damaged copy is rebuilt from the good one
```

Damage **both** copies of a chunk and the download fails with a clear 503
(`No good copy of chunk ...`): bad data is never returned.

---

## 4. Change the settings

All settings are at the top of `docker-compose.yml`. Either edit the default
there, or override it for one run:

```powershell
$env:WORKERS=6; docker compose up -d                 # 6 workers
docker compose up -d --scale worker=6                # same, changes only the number of workers
$env:CHUNK_SIZE=524288; docker compose up -d         # 512 KB chunks
$env:REPLICATION_FACTOR=3; docker compose up -d      # 3 copies of every chunk (needs >= 3 workers)
$env:WORKER_CAPACITY=20000000; docker compose up -d  # 20 MB per worker
$env:AUTO_REPAIR_GRACE=0; docker compose up -d       # automatic repair off
$env:CHUNK_CACHE_MB=256; docker compose up -d        # a bigger chunk cache (0: off)
$env:LOG_FORMAT="json"; docker compose up -d         # JSON log lines, as in Kubernetes (default: text)
Remove-Item Env:WORKERS                              # back to the default
```

(Git Bash / Linux: `WORKERS=6 docker compose up -d`.)

Notes:
- A new chunk size applies to new uploads; old objects keep their chunks.
- A higher replication factor applies to new uploads, and `POST /api/v1/repair` adds the missing copies to old ones.
- Fewer workers: the removed ones count as down, and automatic repair moves their chunks.

### Logs and versions

Every program logs one line per event to its output (`docker compose logs -f controller`):
uploads, downloads, every chunk placed, workers going down and coming back,
repairs, and every request with its route, status and time. With
`LOG_FORMAT=json` (the images' default; the compose file sets `text`) each
line is a JSON object for the ELK stack, e.g.

```json
{"@timestamp": "2026-12-14T17:35:49.287Z", "level": "warning", "service": "controller", "version": "dev",
 "event": "auth.failed", "message": "GET /api/v1/objects: missing or wrong API key", "security": true,
 "reason": "wrong key", "path": "/api/v1/objects", "remote_addr": "127.0.0.1"}
```

Security events (`auth.failed`, `auth.rate_limited`, `auth.registration_limited`,
`access.forbidden`, `chunk.corrupt`) carry `"security": true`. Keys are never
logged. `LOG_LEVEL=DEBUG` adds the requests of health checks and heartbeats.

`GET /version` (controller, no key needed) and `GET /version` on each worker
say which build runs; `GET /api/v1/nodes` lists every worker's version, so a
rolling update can be watched worker by worker.

In its image the controller is served by gunicorn (`gunicorn.conf.py`: one
process, many threads, a graceful stop); `python app.py` is still the way to
run it by hand.

### Images and versions

`scripts/build-images.sh` builds the four images (controller, worker, client,
web) with one version tag; `--push` also pushes them to Docker Hub
(`anshgupta0310/object-store-*`; `REGISTRY` changes that). The Jenkins pipeline
runs the same script.

| Built by | Tag | Example |
|---|---|---|
| Jenkins | `<build number>-<commit>` | `42-ba4262b` |
| hand | `<commit>` | `ba4262b` |
| hand, with uncommitted changes | `<commit>-dirty` (never pushed) | `ba4262b-dirty` |

Every image is also tagged `latest`, but deployments always use the exact
tag. Each image knows its build: `GET /version`, the JSON logs, the web page's
footer and `docker inspect` (OCI labels) all show it. A plain
`docker compose build` says `dev`.

```bash
scripts/build-images.sh --dry-run     # show the commands
scripts/build-images.sh --push        # build and push (docker login first)
```

---

## 5. Restarts and stored data

| Command | Containers | Chunks and metadata |
|---|---|---|
| `docker stop` / `docker start <name>` | stopped / started | kept |
| `docker compose restart controller` | controller restarted | kept: every object is still there |
| `docker compose down` then `up -d` | removed and re-created | kept (in the volumes `worker-data`, `controller-data`) |
| `docker compose up --build -d` | rebuilt | kept |
| `docker compose down -v` | removed | **deleted** (a clean start) |

```powershell
docker compose restart controller
python client.py list                                # still everything
```

---

## 6. Stop

```powershell
docker compose down          # stop; keeps all data
docker compose down -v       # stop and delete all data
```

---

## 7. Run without Docker

One terminal per worker, then the controller, then the client:

```powershell
$env:NODE_ID="worker1"; $env:PORT="5001"; python -m nodes.node_server
$env:NODE_ID="worker2"; $env:PORT="5002"; python -m nodes.node_server
$env:NODE_ID="worker3"; $env:PORT="5003"; python -m nodes.node_server
$env:NODE_ID="worker4"; $env:PORT="5004"; python -m nodes.node_server
python app.py
python client.py
```

Start as many workers as you like, in any order (each registers itself).
Chunks are kept in `data\workerN\`, the metadata in `data\controller\metadata.db` (SQLite).
Ctrl+C in a worker's terminal is the "worker failure". `demo.py` works too,
except for its failure and integrity parts, which use `docker`.

---

## 7b. Run it on Kubernetes (minikube)

`k8s/` holds the whole store as plain manifests, applied with Kustomize
(built into kubectl). Normally the Jenkins pipeline deploys it through Ansible
(section 7c); by hand:

```bash
minikube start --driver=docker --cpus=4 --memory=7g --cni=calico --addons=ingress,metrics-server
kubectl apply -f k8s/namespace.yaml
kubectl -n object-store create secret generic object-store-api-keys \
    --from-literal=API_KEYS='client1=client1-dev-key,client2=client2-dev-key,admin=admin-dev-key'
kubectl apply -k k8s/
kubectl -n object-store get pods             # controller, web x2, worker-0 .. worker-3
xdg-open http://$(minikube ip)/              # the web page, through the ingress
```

| Part | Kind | Why |
|---|---|---|
| controller | Deployment, 1 replica, `Recreate`, its own volume | its state is in memory and its metadata in SQLite: never two at once |
| worker-0 .. 3 | StatefulSet, one volume each, headless Service `worker` | a worker keeps its name (its id in the store) and its chunks across restarts |
| web | Deployment, 2 to 6 pods (autoscaled, section 7g), rolling update with `maxUnavailable: 0` | stateless: replaced with no downtime, scaled with its load |
| ingress | everything to web; nginx in web passes `/api` to the controller | one way in |

Which version runs is the `newTag` in `k8s/kustomization.yaml` (one tag for
all images); a new tag is what makes Kubernetes roll out a new version.

**Security.**
- The namespace enforces Pod Security *restricted*: every pod runs as a
  non-root user, with a read-only root filesystem, no Linux capabilities and
  the default seccomp profile.
- Network policies (enforced by Calico) drop everything by default and then
  allow only these paths:
  - the ingress controller to web;
  - web and the workers to the controller;
  - the controller to the workers.

  So the workers' keyless chunk endpoints are reachable by the controller alone.
- The API keys are a Secret, never a file in git.

**Behaviour checked on minikube.**

| Event | Result |
|---|---|
| Rolling restart of web | 1,204 requests, 0 failed |
| Rolling restart of all four workers | 3,582 requests, 0 failed |
| A worker force-killed | 716 requests, 0 failed; it came back with the same name and disk |
| A controller restart | the API was back after about 5 s, and every object was still there |

```bash
kubectl -n object-store delete pod worker-2              # a worker "fails": Kubernetes brings it back
kubectl -n object-store rollout restart sts/worker       # replace every worker, one at a time
kubectl -n object-store logs deploy/controller -f        # the JSON logs
```

## 7c. Deploy with Ansible

`ansible/` sets up this machine and deploys the store. Everything runs on
localhost.

| Playbook | Runs | For |
|---|---|---|
| `site.yml` | roles `common`, `docker`, `hashicorp_vault`, `minikube`, `elk`, `object_store` | a machine from scratch, by hand; keeps the version running now unless `-e image_tag=...` |
| `deploy.yml` | role `object_store` | one build; Jenkins runs it after pushing the images |

| Role | What it does |
|---|---|
| `common` (sudo) | base packages; the Python libraries for Ansible's Kubernetes and Vault modules; kubectl in `/usr/local/bin`, checked against its published SHA-256 |
| `docker` (sudo) | Docker running; you and Jenkins in the `docker` group (Jenkins is restarted to pick it up) |
| `hashicorp_vault` | starts HashiCorp Vault (`vault/`), unseals it, and sets up who may read which secret (section 7f) |
| `minikube` | starts minikube if it is down (Calico, ingress, metrics-server); waits for the ingress controller; gives Jenkins its own kubeconfig (sudo) |
| `object_store` | puts the API keys in the Secret, applies `k8s/` with every image at one tag, waits for the rollout, then checks through the Ingress that the controller, the web page and all four workers run that tag |

The API keys and the other secrets live in HashiCorp Vault (section 7f).
Ansible reads them from there with its own login, which is in
`ansible/group_vars/all/vault.yml`, encrypted with Ansible Vault. The Ansible
Vault password is never in git: keep it in a file of your own (mode 600) and
pass it with `--vault-password-file`.

```bash
cd ansible
ansible-galaxy collection install -r requirements.yml         # once
V="--vault-password-file ~/.ansible/vault-pass-object-store"

ansible-playbook site.yml -K $V                                 # everything; -K asks for your sudo password
ansible-playbook site.yml --skip-tags sudo $V                   # a machine already set up: no sudo needed
ansible-playbook deploy.yml -e image_tag=42-218c08d $V          # one build (what Jenkins does)
```

To see or change the API keys, see section 7f. After a change, the next
deploy restarts the controller.

**What a deploy does.**
- It writes an overlay to `.deploy/` (not in git) that sets every image to
  `image_tag` and puts a fingerprint (SHA-256) of the API keys in the
  controller's pod. The controller reads its keys only at start, so it
  restarts exactly when the keys change.
- When the tag changes, it first pulls the new controller image onto the node
  (a Job that only starts it). The controller is replaced with `Recreate`, so
  the store is briefly unavailable: about 12 s with the pull inside that gap,
  about half without it. An image that cannot be pulled stops the deploy here,
  with the old version still running.
- It applies the overlay and waits until every Deployment and the StatefulSet
  have finished rolling out. web and the workers roll with no failed
  request.
- It writes the new tag and the tag that ran before to
  `.deploy/deployed.json`: that is what a rollback goes back to.

**Safety.**
- A missing tag, a malformed one, or a `-dirty` build (never pushed) is
  refused before anything is touched.
- Nothing that carries a key or the cluster credentials is ever printed
  (`no_log`).
- Run twice with the same tag, a deploy changes nothing.
- `ansible-lint` passes with the strictest profile (`production`;
  `ansible/.ansible-lint`).

## 7d. The Jenkins pipeline

`Jenkinsfile` runs on every push to the `spe` branch (the GitHub webhook
calls Jenkins). Each gate must pass before the next stage runs, so nothing
that fails a check is ever pushed or deployed.

| Stage | Tool (pinned, in a container) | Fails the build when |
|---|---|---|
| Checkout | git | the tag of this build is `<build number>-<commit>` |
| Secret scan | gitleaks, every commit | a secret is found (`.gitleaks.toml` allows only the documented `*-dev-key` examples) |
| Static checks (in parallel) | bandit; hadolint; ansible-lint; pip-audit | Python issue of medium or high severity; Dockerfile warning; any ansible-lint rule (`production`); a known vulnerability in a pinned package |
| Unit tests, Cluster tests | pytest on Python 3.11, JUnit reports | any test fails (`scripts/ci-test.sh` runs the same thing by hand) |
| Build images | `scripts/build-images.sh` with the newest base images | a build fails |
| Image scan | Trivy, all four images | a CRITICAL vulnerability that has a fix (HIGH ones are reported) |
| Push | `build-images.sh --push-only` | the push fails; what is pushed is exactly what was scanned |
| Deploy | `ansible-playbook deploy.yml` | the rollout or the smoke test fails: the previous version is deployed again |
| Chaos gate | `ansible-playbook chaos-gate.yml` (section 7i) | a worker down for 20 s costs a byte, or the store does not heal: every workload is rolled back with `kubectl rollout undo` |

Every build archives its reports (`reports/`: gitleaks, bandit, hadolint,
pip-audit, Trivy, JUnit, the chaos gate) and `.deploy/deployed.json`.

"Build with Parameters" offers one parameter, `ROLLBACK_DRILL`: it makes the
chaos gate fail on purpose, to show the rollback (section 7i).

**What Jenkins needs.**
- Plugins: Pipeline, Git, GitHub, Credentials Binding, JUnit, Timestamper, HashiCorp Vault.
- Credentials:
  - `vault-approle-jenkins`: kind "Vault App Role Credential", path
    `approle`, with Jenkins' role ID and secret ID
    (`vault_hashicorp_jenkins_role_id` and `vault_hashicorp_jenkins_secret_id`
    in `ansible-vault view group_vars/all/vault.yml`). With it, Jenkins reads
    the Docker Hub login from HashiCorp Vault, and nothing else (section 7f).
  - `ansible-vault-pass`: a secret file holding the Ansible Vault password.
- On this machine: the `jenkins` user in the `docker` group, Ansible, and a
  kubeconfig. `site.yml` sets all of these up.
- The job: Pipeline from SCM, branch `*/spe`, script path `Jenkinsfile`,
  "GitHub hook trigger for GITScm polling". GitHub's webhook points at
  `https://<public address of Jenkins>/github-webhook/` (content type JSON,
  push events).

```bash
scripts/ci-test.sh "not cluster" reports/junit-unit.xml    # the unit test stage, by hand
scripts/ci-test.sh "" reports/junit.xml                     # all tests, as in CI
```

## 7e. Logs in Kibana (ELK)

Every log line of the object store's pods ends up in Kibana, searchable and
on two dashboards. The stack runs on this machine with Docker Compose
(`elk/`); only Filebeat runs in the cluster (`k8s/logging/`).

```
pods (one JSON line per event) -> Filebeat (DaemonSet, namespace logging)
  -> Logstash 192.168.49.1:5044 -> Elasticsearch 127.0.0.1:9200 -> Kibana http://localhost:5601
```

```bash
cd ansible
ansible-playbook site.yml --tags elk --vault-password-file ~/.ansible/vault-pass-object-store
```

Open http://localhost:5601 and log in as `elastic` with the
`elastic_password` from `secret/object-store/elk` (section 7f shows how to
read it). Then go to Dashboards:

| Dashboard | Panels |
|---|---|
| Object store: operations | requests, 5xx, workers that went down, chunks repaired; requests by route and status; p95 latency per service; bytes uploaded and downloaded; versions running (a rollout shows the new version taking over); workers going down and back; repairs; warnings and errors |
| Object store: security | failed sign-ins, rate limits, forbidden access, corrupt chunks; security events over time; 401 and 429 by client address; refused requests; where corrupt chunks were found; the security events themselves |

**What happens to a line.**
- Logstash parses the JSON into `app.*` (`app.event`, `app.status`,
  `app.duration_ms`, ...) and takes the time the service logged it.
- Filebeat adds the pod, container, node and image (`kubernetes.*`).
- Events with `security: true` go to `objstore-security-*`, the rest to
  `objstore-logs-*`; the data view `objstore-*` shows both.
- Logs are kept 7 days.

**Security.**
- Elasticsearch requires a password. It and Kibana listen on 127.0.0.1 only.
- Logstash listens only on the host's address on minikube's network, so the
  pods can send logs and the LAN cannot.
- Logstash writes as `logstash_writer`, which may only create documents in the
  store's two indices.
- Filebeat reads only the object store's log files, read-only, with no Linux
  capabilities. Its API access is read-only: pod and node names, for the labels.
- The passwords are in HashiCorp Vault. Ansible writes them to `elk/.env`
  (mode 600, not in git) for Docker Compose.

The dashboards are generated by `elk/kibana/build_dashboards.py`. After
changing it, run it and then `site.yml --tags elk` to import the result.

## 7f. Secrets in HashiCorp Vault

Every secret of the store is in HashiCorp Vault, which runs on this machine
with Docker Compose (`vault/`, http://127.0.0.1:8200, this machine only). It is
a real server, not dev mode: what it keeps is on a Docker volume, encrypted.

| Secret (KV version 2, mount `secret/`) | Holds | Read by |
|---|---|---|
| `object-store/api-keys` | `client1`, `client2`, `admin` | Ansible: the Secret `object-store-api-keys` |
| `object-store/elk` | `elastic_password`, `kibana_system_password`, `logstash_writer_password`, `kibana_encryption_key` | Ansible: `elk/.env` |
| `object-store/dockerhub` | `username`, `token` | Jenkins: the Push stage |

**Who may read what.** Ansible and Jenkins each log in with their own AppRole
(a role ID and a secret ID). Each login has one policy (`vault/policies/`)
that lets it read its own secrets and nothing else. Neither may write. Their
tokens last 20 minutes. The logins themselves are in
`ansible/group_vars/all/vault.yml`, encrypted with Ansible Vault. Vault
records every request in an audit log (`/vault/logs/audit.log` in the
container), with the secrets hashed.

```bash
cd ansible
V="--vault-password-file ~/.ansible/vault-pass-object-store"
ansible-playbook site.yml --tags vault $V        # start, unseal and set up Vault (after every reboot)
ansible-playbook vault-dockerhub.yml $V          # put the Docker Hub login in: you type the token
```

**The first run** initialises Vault with one unseal key and writes that key
and the root token to `~/.ansible/hashicorp-vault/init.yml`, encrypted with
the Ansible Vault password, never in git. It then creates any secret that does
not exist yet with new random values. The Docker Hub token is the exception:
a person puts it in.

**After a reboot** Vault starts sealed: it cannot read its own data until it
is unsealed. Run `site.yml --tags vault` before deploying. The log stack and
the store keep running while Vault is sealed; only deploys need it.

**See or change a secret** with the root token, in the web UI at
http://127.0.0.1:8200 (method "Token") or on the command line:

```bash
ansible-vault view ~/.ansible/hashicorp-vault/init.yml $V      # the root token
docker exec -it -e VAULT_TOKEN=<root token> objstore-vault-vault-1 \
    vault kv get secret/object-store/api-keys
docker exec -it -e VAULT_TOKEN=<root token> objstore-vault-vault-1 \
    vault kv patch secret/object-store/api-keys client1=<new key>   # then deploy
```

KV version 2 keeps old versions of each secret (`vault kv get -version=1 ...`),
so a mistake can be undone.

## 7g. Autoscaling and load tests

web scales with its load (`k8s/autoscaling.yaml`): a HorizontalPodAutoscaler
keeps between 2 and 6 web pods so that their CPU use averages 60% of what
each pod requests (50m). metrics-server measures the CPU.

| | |
|---|---|
| Scales up | at once, by up to 2 pods every 15 s |
| Scales down | only after 2 minutes of lower load, then 1 pod every 30 s |
| Only web | the controller is one pod by design; each worker owns its disk and name |

`web.yaml` sets no replica count: the autoscaler owns it, so a deploy never
resets it. (Checked: a deploy while web had 3 pods left the autoscaler free
to go on to 5.)

```bash
scripts/load-test.sh web                       # 300 page requests/s for 3 min: watch web scale up, then back to 2
scripts/load-test.sh web 200 5m                # another rate and length
scripts/load-test.sh rollout                   # downloads while web and every worker are replaced: none may fail
kubectl -n object-store get hpa web -w         # in another terminal: the autoscaler live
```

Both run k6 (pinned, in a container) against the Ingress and write their
summary to `reports/`; the web test also writes how the autoscaler moved
(`reports/hpa-*.txt`).

- **web** sends a fixed number of page requests per second, however fast the
  answers come. So more pods mean less CPU per pod, which is what the
  autoscaler aims for. It fails if more than 1% of requests fail or the 95th
  percentile is over 0.5 s.
- **rollout** uploads a random 2 MB object (2 chunks) as client1, then
  downloads it twice a second, bypassing the controller's cache so every
  chunk comes from a worker. Meanwhile it replaces every web and worker pod
  one at a time. It fails if a single request fails or a single download
  differs from the upload (size and SHA-256). Then it deletes the object.
  The controller is not replaced: it is one pod, so replacing it leaves a few
  seconds without the API (section 7c).

The web test's requests are logged like any other, so they show on the
Kibana operations dashboard (section 7e).

**Measured on minikube** (this machine: a 6-CPU VM that also runs ELK,
Jenkins and Vault).

| Test | Result |
|---|---|
| web, 300 requests/s for 3 min | 59,855 requests, 0 failed, 95th percentile 18 ms; web went 2 → 3 → 5 pods, and back to 2 about 3 min after the load stopped |
| rollout, twice | 242 and 243 downloads, 0 failed, every one byte-identical; web and the 4 workers replaced in 51 to 61 s; 95th percentile 83 to 98 ms |

**What limits it here is the machine, not web.**
- At 800 requests/s the whole path topped out at about 320 requests/s, and
  the 95th percentile rose to 3.4 s. Web was not the bottleneck: its pods
  used 65m of the 500m they may use. The time went to the kernel, moving
  packets through Docker's bridge, Calico and the ingress, and to Logstash
  indexing a log line per request.
- That burst also stalled Logstash: heap plus the Beats input's buffers went
  past its 1 GB. Its buffers are now capped and its limit raised
  (`elk/docker-compose.yml`).
- With the download test moving five times the data (4 MB, 5 per second), 29 of
  1,115 downloads failed. Not one failed during the rollout itself. They
  failed in moments when the controller saw all four workers go quiet at
  once for 2 s. At the same times the kernel logged "soft lockup: CPU stuck
  for 23–25 s": the hypervisor had stopped running the VM's CPUs. For the
  demo, keep the machine otherwise idle (close browsers and editors you do
  not need). A failed download now prints the controller's reason.

## 7h. Upload scanning

Every upload is scanned for malware and leaked secrets by the scanner
(`scanner/`), a separate service. The controller sends it each file in the
background and keeps the verdict with the object.

| Verdict | Means | Downloads |
|---|---|---|
| `pending` | not scanned yet (just uploaded, or the scanner is down) | allowed |
| `clean` | nothing found | allowed |
| `infected` | a YARA rule matched (`scanner/rules/`): the EICAR test file, PHP and JSP web shells, PowerShell download-and-run | refused to everyone (403), even the owner; the owner may delete it |
| `sensitive` | a leaked secret: a private key, an AWS access key or secret key, a GitHub token, or a card number (a real brand that passes the Luhn check) | the owner and admins only; clients it was shared with get 403 |
| `unscannable` | larger than the scanner takes (256 MB on Kubernetes) | allowed |

```bash
# the EICAR test file: harmless, but every scanner reports it
printf '%s%s' 'X5O!P%@AP[4\PZX54(P^)7CC)7}$EICAR' '-STANDARD-ANTIVIRUS-TEST-FILE!$H+H*' > eicar.com
python client.py upload eicar.com              # 201, scan "pending"
python client.py info <object_id>              # a moment later: scan "infected", rule EICAR_Test_File
python client.py download <object_id>          # 403: quarantined
```

On the web page the files list has a Scan column. Its Download button is
disabled when the download would be refused, and a file's details list what
the scanner found.

**How it works.**
- The upload answers at once. The verdict follows within a second or so.
- Scanning threads in the controller read the object back the way a
  download does (checksums checked) and stream it to the scanner, which
  reads it in 1 MB blocks. A pattern that crosses two blocks is still found.
- When the scanner cannot be reached, uploads and downloads go on as
  before. Every 30 s, and once at start, every object without a verdict is
  queued again. Objects stored before scanning existed are scanned too.
- The verdict is a field of its own (`scan` in the metadata). A client cannot
  set it: custom metadata named `scan` stays custom metadata.
- A finding never holds the secret: only its kind, its position and a hint
  (`AKIA…RL3D`, `visa …1111`). Findings are logged and shown in Kibana.

**The scanner is boxed in.** It parses files anyone may upload, so in
Kubernetes:
- only the controller may connect to it, and it may connect nowhere: a
  network policy denies all egress;
- it has no service account token and no credentials, runs as a non-root
  user, has a read-only filesystem and no Linux capabilities;
- it is stateless: it scales from 1 to 5 pods at 70% of its 100m CPU
  request, and is replaced with no downtime.

**In Kibana** the security dashboard has a scanning row:
- uploads scanned, infected uploads, uploads with secrets, downloads blocked;
- the verdicts over time;
- the quarantined and sensitive files, with their owners.

The events are `scan.infected` and `scan.sensitive` (security events),
`download.blocked`, and `scan.clean`.

To add a rule, put a `.yar` file in `scanner/rules/`: each rule needs a
`description` and a `severity` in its `meta` (a test checks). The verdict
records a fingerprint of the rules that gave it.

## 7i. The chaos gate and automatic rollback

A deploy that passes its smoke test is not yet trusted. The store promises
that it loses nothing when a worker dies, so after every deploy Jenkins takes
one down for 20 s and checks. If the new version does not keep that promise, it is rolled
back.

**The gate** (`scripts/chaos_gate.py`, run by `ansible/chaos-gate.yml`):

| Step | Passes when |
|---|---|
| store ready | the controller and all 4 workers answer at the version just deployed |
| upload a test file | 2.5 MB of random bytes is stored as 3 chunks, each on 2 different workers, at least one of them on `worker-3` (it uploads again, up to 5 times, until one is) |
| take a worker down | the worker StatefulSet is scaled from 4 to 3, so Kubernetes does not start `worker-3` again, and the pod is deleted with 1 s to stop (then SIGKILL): a crash, not a tidy shutdown |
| download while the worker is gone | every byte matches (SHA-256), read from the workers (`Cache-Control: no-cache`), not from the controller's memory |
| keep it down for 20 s | the controller counts `worker-3` as down, the pod stays gone, and a download every 5 s still matches byte for byte |
| the worker comes back | scaled back to 4: `worker-3` returns with the same name and the same disk, and registers again at the new version |
| both copies restored | every chunk of the file has 2 good copies again; the controller checks each copy's checksum on the worker's disk |
| download after healing | every byte matches once more |

Why 20 s: long enough that the controller notices the worker is gone and
serves everything from the other copies for a while, and short enough to stay
inside the controller's repair grace. A worker must be counted down for 30 s
before its chunks are copied elsewhere, so the gate tests failover, not
repair. Change it with `-e chaos_hold=<seconds>`.

The test file is deleted whatever happens, and the worker count is put back
even when a step fails. If the gate itself dies half-way, the playbook (and
`rollback.yml`) scale the workers back to what `k8s/worker.yaml` asks for.
The gate signs in as the admin
client, whose key comes from Vault and reaches the script only through its
environment. Its report is `reports/chaos.json`, archived with the build.

**The rollback** (`ansible/rollback.yml`), when the gate fails:
- reads the version that failed and the one before it from
  `.deploy/deployed.json`;
- waits (up to 3 min) until every worker the gate killed is back and ready.
  Otherwise a StatefulSet changed while a pod is being recreated brings that
  pod back at the old revision, the rolling update deletes it, and the two
  repeat forever (a drill build once hung on `worker-0` like this);
- runs `kubectl rollout undo` on every Deployment and StatefulSet of the store
  still at the failed version: controller, web, scanner, and the worker
  StatefulSet, which goes back one pod at a time;
- waits for each rollout, then requires every workload at the old version;
- checks, as after a deploy, that the old version answers through the Ingress
  and that all 4 workers are alive at it;
- records what runs now in `.deploy/deployed.json`.

The build stays red: the new version was rejected.

**Markers in Kibana.** Every deploy, gate result and rollback is written to
Elasticsearch as one log line (`app.service: pipeline`, events `deploy.done`,
`chaos.passed`, `chaos.failed`, `deploy.rolled_back`). It is written with
Logstash's own user, which may only add log lines. On the operations
dashboard, every chart over time draws them as vertical lines labelled with
the version:
- blue: a deploy;
- green: the gate passed;
- red, dashed: the gate failed, or a rollback.

A row below counts them and lists each one. If ELK is down, the marker is
skipped with a warning: a deploy never fails because of it.

**Try it by hand** (the store deployed, Vault unsealed):

```bash
cd ansible
V="--vault-password-file ~/.ansible/vault-pass-object-store"
ansible-playbook chaos-gate.yml $V                     # passes in about 35 s
ansible-playbook chaos-gate.yml -e chaos_drill=true $V # kills BOTH copies of a chunk: fails
ansible-playbook rollback.yml $V                       # the version before comes back (about 1 min)
```

In Jenkins: "Build with Parameters", tick `ROLLBACK_DRILL`, Build. Every stage
passes up to Deploy. The gate fails, the rollback runs, and the build is red,
with the previous version running again.

The drill fails for a real reason. With both copies of a chunk gone, the
download gets 503, "No good copy of chunk 0". That is what the gate would
report for a release that broke replication.

Measured on this machine:
- gate: passed in 33 s: `worker-3` down 20 s with 5 downloads, all byte-identical;
  back 9 s after the scale-up (the controller logged it down for 24 s, and
  started no repair);
- drill: failed in 5 s, at "download while the worker is gone";
- rollback: 4 workloads undone, everything checked, in about 1 minute.

In the drill Kubernetes restarts both killed workers at once (there is no
hold): the download fails before they are back.

## 8. Run the tests

```powershell
pip install -r requirements-dev.txt
python -m pytest tests                    # all ~590 tests, about 2 minutes, no Docker needed
python -m pytest tests -m "not cluster"   # the fast ones only (seconds)
python -m pytest tests/test_auto_repair.py -v     # one file, every test name shown
```

---

## 9. Troubleshooting

| Problem | Fix |
|---|---|
| `401 Missing or wrong API key` | send a key: `-H "Authorization: Bearer client1-dev-key"` with curl, `$env:API_KEY = "client1-dev-key"` for `client.py` (see "Read this first") |
| `403 Only an admin may do this` | `/nodes`, `/replication`, `/repair`, `/cleanup`, `/cache` and `/internal/workers/<id>/chunks` need `admin-dev-key` |
| `404` for an object you just uploaded | it was uploaded with another client's key: use the same key (or `admin-dev-key`), or check `$env:API_KEY` |
| `Error: No such container: worker2` | the containers are `object-store-worker-1` .. `-4`: `docker stop object-store-worker-2` |
| `port is already allocated` / 5000 in use | something else uses port 5000: `$env:API_PORT=5050; docker compose up -d`, then use `http://127.0.0.1:5050` (`$env:API_URL="http://127.0.0.1:5050/api/v1"` for the client and the demo) |
| a worker never shows up in `/nodes` | `docker compose logs worker`: it prints "registered" or "not reachable, retrying" |
| upload gives 503 "Not enough storage" | fewer than 2 live workers with room: start workers, or raise `WORKER_CAPACITY` |
| `curl` in PowerShell prints odd errors | use `curl.exe` |
| Git Bash turns `/files/x` into `C:/Program Files/Git/files/x` | prefix the command with `MSYS_NO_PATHCONV=1` |
| the controller will not start: "Cannot read the metadata file" | the saved metadata is damaged; `docker compose down -v` starts clean |
| Linux: the client container cannot save downloads | `mkdir -p downloads/client1 downloads/client2 && chmod 777 downloads/*` |
