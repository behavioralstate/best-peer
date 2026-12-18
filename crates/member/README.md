# windlet-node member

`windlet-node member` puts this machine on a door that places work on peers, by dialling out: the person registers the
machine at the door and is shown its key once; the peer then holds the door's event stream open, reports the card's
readings every few seconds, and when the door places an order on it, pulls the image, runs the container on the card
in a closed box and reports the facts. It serves no inbound port; an order that asks for a network gets a door out,
beside it, and an order that asks for a port answers through that door, down a tunnel the peer itself opens to the
door's gateway. What it reads and sends is the member contract below: a door that speaks it can take members, and it
sets the settings it may set by their names here (`WINDLET_NODE_MEMBER_*`).

It is Linux only, built on this workspace's crates: `windlet-node-gpu` (the device shape the readings are written
from), `windlet-node-nvml` (an NVIDIA card, through its driver), `windlet-node-amdgpu` (an AMD card, through the amdgpu
driver), `windlet-node-runtime` (the container runtime and its closed box) and `windlet-node-docker` (Docker, with an NVIDIA
card handed over by its NVML UUID and an AMD card as `/dev/kfd` and its own render node).

## Run it on a GPU host

Linux x86_64 with an NVIDIA card, its driver loaded, and Docker with the NVIDIA Container Toolkit configured as
Docker's `nvidia` runtime (`sudo nvidia-ctk runtime configure --runtime=docker`, then restart Docker): the node hands
the card to a container as `docker run --gpus` does, and a Docker that reaches the card through the toolkit's CDI spec
alone refuses that, so every order fails at start (`could not select device driver "nvidia"`). Or Linux x86_64 with an
AMD card ROCm supports, the amdgpu driver and ROCm installed (`/opt/rocm/.info/version` says its release, which the node
reports as the card's `rocm` version), and Docker with no toolkit: the node hands the card to a container as
`/dev/kfd` and that card's own render node. A host with both is offered with both. Register the node on the
site first: the site shows its key once. The node also makes each order's disk as an ext4 file system on a loop device,
so the host runs windlet-node's disk helper (`windlet-node-disk`, installed as [the workspace's README](../../README.md#run-as-a-service-with-the-disk-helper) says), which alone mounts; the node never does.

**A card split with MIG** (a data-centre card such as an A100 or H100) is offered as its instances, each a device of
its own, and not as the card. Turn MIG on and make the instances before the node starts, as root:
`nvidia-smi -i 0 -mig 1`, then `nvidia-smi mig -i 0 -cgi 1g.10gb,3g.40gb -C` (the profiles are the operator's choice;
`nvidia-smi mig -lgip` lists the card's). A card that answers that MIG is pending is still whole until it is reset
(`nvidia-smi -i 0 -r`, or a reboot), and is offered whole until then. The node reads them at every readings tick: each instance by its `MIG-…`
UUID, with its own memory and `slicing: mig`, and no temperature, power or utilisation of its own. An order placed on
one is handed that instance alone, as `docker run --gpus device=MIG-…` does, so orders on the instances of one card run
side by side, one per instance. A card with MIG on and no instances made offers nothing. A consumer card has no MIG and
is offered whole.

```bash
cargo build --release --locked -p windlet-node
export WINDLET_NODE_MEMBER_DOOR=https://<the door>
export WINDLET_NODE_MEMBER_ACCOUNT=<your account id, as the site shows it>
export WINDLET_NODE_MEMBER_NODE=<the node's name, as you registered it>
export WINDLET_NODE_MEMBER_NODE_KEY=<the key the site showed once>
target/release/windlet-node member
```

To keep it running, run it as a service ([below](#run-as-a-service)) rather than from a terminal.

**A node a door onboards** is set up by a startup script the door shows its administrator once, for the machine. The script writes `/etc/windlet-node-member/env` with `WINDLET_NODE_MEMBER_DOOR`, `WINDLET_NODE_MEMBER_ACCOUNT` (the
fleet's), `WINDLET_NODE_MEMBER_NODE`, `WINDLET_NODE_MEMBER_ONBOARDING_TOKEN`, `WINDLET_NODE_MEMBER_DATA` and `WINDLET_NODE_MEMBER_JOB_MEMORY` (what the command named, or the machine's `MemTotal` in
whole GiB less 8, 1G at least, since it runs nothing but the node), `WINDLET_NODE_MEMBER_DISK_FLOOR` and `WINDLET_NODE_MEMBER_IMAGE_BOUND` when the command named them, then starts the node as its service; no key is shown or pasted. Given the token and no
key, the node makes a key of its own, 32 random bytes in hex, kept as `<WINDLET_NODE_MEMBER_NODE>.key` in `WINDLET_NODE_MEMBER_DATA`, mode 0600,
and claims its onboarding at `{WINDLET_NODE_MEMBER_DOOR}/api/best/auth/node-onboarding` with the account, its name, the token and the
SHA-256 of its key, never the key. It claims again after a 5xx, a 408, a 429 or no answer, backing off to a minute (a 429's `Retry-After` is waited, never less than the back-off),
until the platform confirms; then it runs on its own key as any node does. The claim is the same at every start: the
platform answers it again for the key it holds, so a restarted node goes on. A token the platform refuses (spent,
expired, not this node's, or the node retired) stops the node with exit code 3, as a refused key does. A key file
others could read, or one the node did not make, refuses the start naming it.

The node refuses to start, naming the variable, when one is missing or does not read (a key with a character an HTTP
header cannot carry included, without showing it); when neither an NVIDIA card with its driver loaded nor an AMD card
the amdgpu driver runs, with ROCm installed, is there (it names what each driver said); or when Docker does not
answer; or when `WINDLET_NODE_MEMBER_DATA` cannot be used (it names what is wrong) or another member holds it. It stops on
Ctrl+C, SIGTERM or SIGHUP (its terminal closed).

**Its records.** The node keeps a record of each order it runs in `WINDLET_NODE_MEMBER_DATA`, so it stops only what it started and
ends every order it heard. A record is written when the placement is heard, before any pull, and given the container's
id once the container starts; it carries the node's name and the SHA-256 of the account id (never the account, never
the key). It is removed once the platform has taken the order's terminal fact, or refused it as a fact it will never take
(400, 409, 410, 422), except for an order whose output is still uploading, whose record goes once the output is
stored or failed; not when the fact is queued, and not on a 401, 403 or 404, which say nothing about the fact, so
a node killed in between, or turned away, tells it again at its next start. Each write is synced, the directory too,
and the node holds an exclusive lock on `WINDLET_NODE_MEMBER_DATA` for as long as it runs. Each container carries its order's id as its
name, on windlet-node's label (`windlet-node.name`), so a record with no container is first asked of the engine by that
name at start: a node killed between the container's start and the write of its id leaves a container its record
still finds. If the record cannot be given its container's id, the container is stopped and the order told
`JobFailed`: a run whose record does not name its container is not left to run on.

At start, beside the readings and before the stream is opened, the node reads the records an earlier run left (a
node killed, or a machine that lost power, while an order ran), within the call's bound: records not read in time are
not handled at this start and the start goes on, and a Ctrl+C, SIGTERM or SIGHUP meanwhile is heard. Only regular files are read, and the read changes nothing:
the node sets aside what does not read and removes what was left half-written itself, from a read that came back
within the bound, and that setting aside is itself bounded by the call's bound, so a read or a clean-up given up on
changes nothing it was not given. A record whose write fails leaves no half-written file behind. The records' handling then goes on beside the
stream, each record on its own. For
each record of this node and this account: a record with a container holds its device from the start, as a running
order does (a placement on it is refused with `JobFailed`, "its device is still held by an order that did not stop",
and a placement of that same order is passed over), and its container is stopped, tried again after a wait that
doubles from five seconds to a minute until a stop works or the engine no longer has it; only then is its order told
`JobFailed` with the reason "the node that ran it was restarted" and its device released, and the record goes once the
platform has taken that. A record with no container holds its device the same while the engine is asked, within the call's bound, for a
running container carrying its order's id as its name: one found is written into the record and ended as above; when
the engine says there is none, its order is told the same at once. An engine that errs or does not answer in time is
logged once, without the device, and asked again after a wait that doubles from five seconds to a minute until it
says; until then nothing is told and the device stays held. The one error not asked again is a runtime saying it finds
no container by name at all, since asking again would be asking forever: it is logged once, the device released and
the order told the same at once. Records of another node or another account are
left alone and counted in the log; a record that does not read is moved to `runs/broken/` and logged once; a record
left half-written (`.partial`) is removed and counted. The node touches only a container it recorded or one carrying the name of an order it recorded, so a
windlet-node or anything else on the same engine is left alone.

## Install and upgrade

On a Linux x86_64 host with Docker, as root:

```bash
curl -fsSL https://github.com/windlet-io/Windlet.Node/releases/latest/download/install-member.sh | sudo sh
```

[`install-member.sh`](../../packaging/install-member.sh), published with every release, does what [Run as a
service](#run-as-a-service) says and installs windlet-node's disk helper as [the workspace's
README](../../README.md#run-as-a-service-with-the-disk-helper) says, from the latest release's Linux archive (loading
the `loop` module when the host has not). Before it changes anything it checks the archive and `latest` against the
release's `SHA256SUMS`, and that the release carries an `install-member.sh` that matches them, the one its upgrades run;
the copy piped into `sh` is not checked, so take it from the release. `SHA256SUMS` itself must be signed by
windlet-node's release key (`SHA256SUMS.sig`): the installer holds the key's public half, keeps it as
`/etc/windlet-node-member/release-key.pem`, and installs nothing from a release whose signature does not match; the
upgrades check every later release against the key kept there, so a release that was not signed with windlet-node's key
never reaches a host, even one whose account upgrades its nodes automatically. It keeps `/etc/windlet-node-member/env` when it is
there (a door's startup script writes it first, then runs the installer) and makes one with `WINDLET_NODE_MEMBER_RELEASES`
set to where it read the release when it is not; an env whose `WINDLET_NODE_MEMBER_DATA` is not `/var/lib/windlet-node-member`
is warned of, since the upgrades answer the node there alone. It also sets up the root side of [upgrades on their
own](#upgrades-on-their-own): the `upgrade` directory, `/usr/local/lib/windlet-node-member/upgrade` and
`windlet-node-member-upgrade.path`. It puts the node's user in no docker group and installs the Docker guard it reaches
the engine through ([The Docker guard](#the-docker-guard)). It installs the node's firewall too ([The node's firewall](#the-nodes-firewall)), which
needs `nft` (nftables), unless run with `--no-firewall`. It starts the node at boot when it first installs it, and on a later run leaves it as
the owner set it. Run with `--tune-docker`, it also sets Docker's `max-concurrent-downloads` to 8 in `/etc/docker/daemon.json`,
keeping the file as it was as `daemon.json.before-windlet-node`, and reloads Docker, leaving Docker's settings alone when
they already say it, when `dockerd` is not on root's `PATH`, or when `dockerd --validate` refuses the change. Run
again, it upgrades the host to the latest release and restarts the node, so the orders it was running end as stopped:
do it when the node is not rented. `--version <x.y.z>` installs that release instead of the latest, and `--build
<sha>` installs only when that build is the release's. `latest`, beside the archives, names a release's build: the commit
`windlet-node member` says it runs, which is what a door names as `wanted_build`.

A host may also take the binary from a release, or build it, and set it up by hand as [Run as a
service](#run-as-a-service) says. An upgrade is then a newer `windlet-node` binary in its place and `systemctl restart
windlet-node-member`, so the orders it was running end as stopped: do it when the node is not rented. A node checks for
a newer build only when `WINDLET_NODE_MEMBER_RELEASES` names where its builds are released ([Settings](#settings));
unset, as it is when set up by hand, it makes no check.

### Upgrades on their own

A node upgrades itself when the door says so: the door answers every readings with the build it wants on its nodes
(`wanted_build`) and the account's choice (`upgrades`, `automatic` or `manual`). A node on another build, of an
automatic account, drains: its readings say `Draining`, so the door places no order on it, and the orders it runs run
to their end. Once two readings have said so, and it runs no order, holds no record of one and has no fact or output
left to send, it asks its installer for the build by writing `wanted`, the build's sha, in the `upgrade` directory of
`WINDLET_NODE_MEMBER_DATA`, which the installer made. The node never holds root, never runs the installer and never
checks a checksum. Root's side (`install-member.sh`'s) installs the build only when it is the latest released and its
installer matches the release's `SHA256SUMS`, writes `pending` before it installs, and
puts the build back when the node, up on it, has not written `accepted` in time (600 seconds, or
`WINDLET_NODE_MEMBER_UPGRADE_BOUND` from 60 to 1200 set on `windlet-node-member-upgrade.service`); a build it does not install is
answered in `refused`, and the node then stops draining, takes orders again and asks again after its bound (20
minutes). The last build root put back goes with every reading (`FailedBuild`). That side is whatever installed the
node as root, never the node: a node with no `upgrade` directory stays on its build, and logs once that its account
upgrades its nodes automatically and how to upgrade it by hand. A machine whose env says
`WINDLET_NODE_MEMBER_UPGRADES=manual` stays on its build whatever its door says, and logs the same once for each build the
door wants: the door cannot change that setting.

### The Docker guard

A user in the docker group can do anything root can, so the node's user is in none. It reaches the engine through
`windlet-node-docker-guard`, which systemd starts on `/run/windlet-node-docker.sock` (a socket the node's group alone opens)
as a user of its own, `windlet-node-guard`, the one in the docker group; the node's unit sets `DOCKER_HOST` to it. The
guard answers the node's user alone and passes on to the engine only the calls a member makes:

- the engine's own answers about itself, its events, and its containers listed by the member's label;
- a container made only as the member makes one: its label on it; every capability dropped and no new privileges; no
  privilege, added capability or host namespace; devices only an NVIDIA card's request or an AMD card's nodes; binds
  only from the disk helper's disks and of the node's own binary, read-only, through no link and no directory the
  node's user can change; ports only on `127.77.0.1`; and a network that is none, or a closed one or the doors' one
  the member made, never the engine's default;
- a body only on the calls that take one (a container, a network, a connection), passed on as the guard read it: a key
  set to null left out, and two keys that differ only in case refused, since the engine reads a key whatever its case;
- calls on a container or network only when it carries the member's label, so the owner's own are never stopped,
  read, removed or joined;
- pulls (never an import), removing an image only when nothing uses it, a prune only by the label no image has, and a
  reference given back only to the image the engine held under it before the member pulled it;
- the two networks a member makes, a closed one and its doors' one.

Anything else (exec, build, commit, copying files in or out, volumes, plugins, swarm) is refused with 403, saying why,
and logged in the guard's journal. A fault of the node's, or a node someone else drives, so gets no further than the
boxes it makes for its own jobs. Its binds need the disk helper: an order's disk made anywhere else is refused.

### The node's firewall

Docker boxes a job, and the firewall holds what is around the box, so a fault of the node's or of a job's door does not
reach the owner's network. `install-member.sh` installs it as `windlet-node-member-firewall`, an nftables table
`inet windlet_node_member` loaded before the node starts (the node does not start without it, and a restart of the node
loads it again, reading the door's address from the env):

- **The node's user** (`windlet-node`) reaches no private, loopback, link-local, CGNAT or multicast address but DNS, the
  address its jobs' ports are published on (`127.77.0.1`) and its own door's, so a door at a private address, on the
  LAN or this machine, is still reached.
- **A job's port** is published on `127.77.0.1`, which only the node's user and root reach: no other process of the
  host reaches a job past the platform.
- **A job's door** (its proxy and relay) runs on the node's own Docker network, `windlet-node-doors`, whose bridge is
  `bp-doors` and whose containers do not reach each other. From it nothing reaches a private address but DNS, nothing
  reaches the host, and nothing but its relay opens a connection into it. The job itself is on a network of its own
  that reaches only its door.

A host whose own firewall does this runs the installer with `--no-firewall`, which removes the node's.

## Run as a service

Docker's socket is root on the host: whoever reaches it can run a container that mounts `/`. So the node never runs
as the owner's own login, as any user that can `sudo`, or as a user in the `docker` group: it reaches the engine only
through the Docker guard ([The Docker guard](#the-docker-guard)), and a bug the platform can reach stays in a user that
owns nothing but the node's records: the user and group `windlet-node`, the ones windlet-node's disk helper answers. The
installer does all of this; by hand, as root, once (`useradd` is skipped when the host already has the user, for a
door it serves too):

```bash
cargo build --release --locked -p windlet-node
install -m 0755 target/release/windlet-node /usr/local/bin/windlet-node
install -m 0755 target/release/windlet-node-docker-guard /usr/local/bin/windlet-node-docker-guard
useradd --system --home-dir /var/lib/windlet-node-member --shell /usr/sbin/nologin --user-group windlet-node
useradd --system --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin --user-group windlet-node-guard
usermod --groups docker,windlet-node windlet-node-guard
install -m 0644 packaging/windlet-node-docker-guard.socket packaging/windlet-node-docker-guard.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now windlet-node-docker-guard.socket
install -d -m 0700 -o root -g root /etc/windlet-node-member
install -m 0600 -o root -g root /dev/null /etc/windlet-node-member/env
```

A release's `windlet-node` (built on glibc 2.35) serves in place of the one built here. Either must run on glibc 2.36: the
node runs this same binary as the door of an order's network, in `gcr.io/distroless/cc-debian12`, so a binary built on a
host with a newer glibc fails every order that names a network or a port ("the node could not open the order's network").

`id windlet-node` must then list `windlet-node` and nothing else: not `docker`, not `sudo`, not `wheel`, not `adm`. The
node's unit sets `DOCKER_HOST=unix:///run/windlet-node-docker.sock`, the guard's socket, which only its group opens; the
guard's own user, `windlet-node-guard`, is the one in the `docker` group, and logs in to nothing. The card is
reached through `/dev/nvidia*`, which the driver makes readable to every user, so no other group is needed. An AMD
card is read from sysfs, which every user may read; a container handed one joins the groups that own `/dev/kfd` and
its render node, so the node's user needs neither.

`/etc/windlet-node-member/env`, edited as root (systemd reads it before it drops to `windlet-node`, so the node's user cannot
read it back). Example values only:

```bash
WINDLET_NODE_MEMBER_DOOR=https://door.example
WINDLET_NODE_MEMBER_ACCOUNT=<your account id, as the site shows it>
WINDLET_NODE_MEMBER_NODE=<the node's name, as you registered it>
WINDLET_NODE_MEMBER_NODE_KEY=<the key the site showed once>
WINDLET_NODE_MEMBER_DATA=/var/lib/windlet-node-member
```

A door may write this env file itself, in a startup script it gives a new machine: with
`WINDLET_NODE_MEMBER_ONBOARDING_TOKEN` in place of `WINDLET_NODE_MEMBER_NODE_KEY`, and the settings it chose for the
machine, then the node claims its onboarding with the token and the key it makes.

`/etc/systemd/system/windlet-node-member.service` is [`packaging/windlet-node-member.service`](packaging/windlet-node-member.service).

Then `systemctl daemon-reload && systemctl enable --now windlet-node-member`, and `journalctl -u windlet-node-member -f` reads its
log. `StateDirectory=` makes `/var/lib/windlet-node-member` the `windlet-node` user's, mode 0700, as `WINDLET_NODE_MEMBER_DATA` must be. A crash
or a start refused is started again after ten seconds; exit code 3 is not, since it means the key or the onboarding
token was refused and starting again cannot mend that: register the node again, write the new key to the env file and
`systemctl restart windlet-node-member`. Exit code 4 is the node restarting itself to run on settings the platform set ([Settings](#settings)), and it is started again after ten seconds too; a node not run as a service must be started again by whoever runs it. SIGTERM, which `systemctl stop` sends, stops the node's containers and tells their
orders before it exits.

**Docker's `userns-remap`.** A job never runs as root inside its container: it runs as uid 65534. If
`/etc/docker/daemon.json` sets `userns-remap`, keep it: every user inside a container is then an unprivileged user on
the host, a second wall behind the closed box. The node needs nothing changed for it.

**A desktop shared with the node.** The defaults give the node's jobs half the machine. On a desktop someone also works
at, give them less, and keep room on the disk. For example, on a 64 GiB, 16-core desktop with a 2 TB disk:

```bash
WINDLET_NODE_MEMBER_JOB_MEMORY=16G
WINDLET_NODE_MEMBER_CPUS=4
WINDLET_NODE_MEMBER_IMAGE_BOUND=15G
WINDLET_NODE_MEMBER_DISK_FLOOR=200G
```

`WINDLET_NODE_MEMBER_JOB_MEMORY` below 16G takes no order (the smallest size's floor); the owner's own use of the card is watched
as it always is (`WINDLET_NODE_MEMBER_BUSY`), so a card in use takes no new order; an AMD card's is not read, so it is never told busy.

**What a card sells as.** A card sells as every size whose floors it and the node meet, and as the one offer whose model
names it, its GPU model's offer on the menu (get-menu); an order by size takes the smallest free card whose floors it and
the node meet. No card is kept for a larger size: a node that still sets `WINDLET_NODE_MEMBER_SMALLEST_SIZE` warns at start that it
is no longer read. The menu holds the floors; today they are:

| Size | Device memory | CUDA | Host memory the node's jobs share (`WINDLET_NODE_MEMBER_JOB_MEMORY`) |
|---|---|---|---|
| small | 8 GiB | 12 | 16G |
| medium | 24 GiB | 12.8 | 24G |
| large | 32 GiB | 12.8 | 28G |
| xlarge | 80 GiB | 12 | 48G |

A card meets a device memory floor when it reports no more than 3% less: what the driver keeps never takes it off its
size, so an RTX 5090 (31.8 GiB) is a large card and an RTX 4090 (23.99 GiB) a medium one. Two orders at once on two cards
need their floors together, so a node with two 32 GB cards gives both at large with `WINDLET_NODE_MEMBER_JOB_MEMORY=56G`. A host never gives its jobs all its nominal memory (a 32 GB host has about 31 GiB of `MemTotal`), so each host memory floor sits under a round host: large's 28G fits the 30G a 32 GB host gives. The host
page on the site shows which offer each card sells as and, when a larger size is not offered, the floor that stops it and
by how much.

### On a personal machine

A machine its owner also uses, at home or at work, holds the owner's own files, network and logins: what a job may reach
is the owner's to choose, not the door's. Beside what [Install and upgrade](#install-and-upgrade) sets up:

- **Write the limits in the env.** `WINDLET_NODE_MEMBER_JOB_MEMORY`, `WINDLET_NODE_MEMBER_CPUS`, `WINDLET_NODE_MEMBER_JOB_PIDS`
  and `WINDLET_NODE_MEMBER_JOB_FILES` written in `/etc/windlet-node-member/env` are ceilings the door may lower and never
  raise; `WINDLET_NODE_MEMBER_JOB_NETWORK=off` there stays off ([Settings](#settings)).
- **Pin what the door should not touch at all**, such as
  `WINDLET_NODE_MEMBER_PINNED=WINDLET_NODE_MEMBER_JOB_NETWORK,WINDLET_NODE_MEMBER_BUSY,WINDLET_NODE_MEMBER_DISK_FLOOR`, with
  `WINDLET_NODE_MEMBER_BUSY=on`, so the node stops taking orders while the owner uses the card.
- **Name the registries.** `WINDLET_NODE_MEMBER_REGISTRIES` set to the team's own registry (the door's is always allowed)
  keeps public images off the card: a job's image is code that runs beside the owner's.
- **Keep the driver and the container toolkit current.** A job is boxed (no capabilities, a read-only root, no network
  unless its order asks, an unprivileged user), so what is left is the kernel, the NVIDIA driver and
  nvidia-container-toolkit, whose escapes are fixed in their updates: install them as they come.
- **Stay on a build by hand** with `WINDLET_NODE_MEMBER_UPGRADES=manual`, when the owner reads each release before it runs
  ([Upgrades on their own](#upgrades-on-their-own)).
- **Keep the firewall** ([The node's firewall](#the-nodes-firewall)): it is what keeps a job's door and the node off
  the owner's LAN and loopback services.
- **Give the node a store key of its own.** A team's own store (`WINDLET_NODE_MEMBER_STORE`) is read and written with the
  machine's key, for whatever an order names: give it a bucket or a prefix of its own, and a key that reaches it alone.

## Settings

Read from the environment at start and never printed. Eighteen of them the node's account can set from the platform, per node, over what the environment says.

By default a job gets half the host's CPU, its size's host memory out of half the host's RAM that the node's jobs share (16 GiB, the smallest size's floor, when half is less and the host keeps 8 GiB beside it), the whole card (or the one MIG instance it was placed on), a bounded image and a bounded pull, and every
ceiling can be raised to the full box, never past it: a value above what the host has is refused at start, naming its
variable. The cores and the memory are checked against the host at start; the disk floor and the image's bound are not,
since Docker's disk is known only once the engine answers.

**What the platform can set.** `WINDLET_NODE_MEMBER_JOB_NETWORK`, `WINDLET_NODE_MEMBER_DISK_FLOOR`, `WINDLET_NODE_MEMBER_IMAGE_BOUND`, `WINDLET_NODE_MEMBER_PULL_BOUND`,
`WINDLET_NODE_MEMBER_PULL_LONGEST`, `WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR`, `WINDLET_NODE_MEMBER_JOB_MEMORY`, `WINDLET_NODE_MEMBER_CPUS`, `WINDLET_NODE_MEMBER_JOB_PIDS`, `WINDLET_NODE_MEMBER_JOB_FILES`, `WINDLET_NODE_MEMBER_LOG_BOUND`,
`WINDLET_NODE_MEMBER_BUSY`, `WINDLET_NODE_MEMBER_BUSY_MEMORY`, `WINDLET_NODE_MEMBER_BUSY_UTILISATION`, `WINDLET_NODE_MEMBER_BUSY_AFTER`, `WINDLET_NODE_MEMBER_FREE_AFTER`, `WINDLET_NODE_MEMBER_READINGS_SECONDS` and
`WINDLET_NODE_MEMBER_UPDATE_CHECK`, and nothing else: any other name in the readings' answer is ignored, so the platform cannot reach what is trust or bootstrap
(the address, the account, the key, `WINDLET_NODE_MEMBER_DATA`, the registries, cleartext, the releases, the runtimes and the disk helper).

- Each readings' answer carries `settings`, the name to the text an env file would hold, for what the account set. A name it leaves out is the machine's own, from this environment or the default, so a value merely present in the env file holds only until the account sets another. An empty `settings` means nothing is set any more. An answer with no `settings`, from an older platform or one the node cannot read, changes nothing at all.
- `WINDLET_NODE_MEMBER_PINNED` names the settings the platform may not change: the node ignores the answer's value for them and says so in its readings.
- What the machine's owner writes in the env holds against the platform: a `WINDLET_NODE_MEMBER_JOB_MEMORY`, `WINDLET_NODE_MEMBER_CPUS`, `WINDLET_NODE_MEMBER_JOB_PIDS` or `WINDLET_NODE_MEMBER_JOB_FILES` the env sets, the platform may lower and never raise; a `WINDLET_NODE_MEMBER_JOB_NETWORK=off` there it never turns on; and it never lowers `WINDLET_NODE_MEMBER_DISK_FLOOR` below the env's value, or below the default when the env sets none. A value past them is refused, as below.
- Each value that differs from what the node runs on is checked as the environment is, one at a time on top of those accepted so far. When the engine says how much is free on the disk where it keeps its images, counting the images waiting for a next order that the node can let go of, a `WINDLET_NODE_MEMBER_DISK_FLOOR` past that is refused too, and a `WINDLET_NODE_MEMBER_IMAGE_BOUND` past what it can give above the floor being applied (`0`, no bound, always passes); the floor is checked first. When the engine does not say, the value is accepted. Going back to the machine's own value is not held to the disk.
- A refused value is not applied: the node keeps running as it was, with the value it had, says why in every reading and logs it once for each value.
- What passes, once it has differed from `WINDLET_NODE_MEMBER_DATA/settings.json` for 3 readings in a row, so several commands in a row cost one restart, and once the node runs no order and has nothing left to send, is written to that file (name to text, mode 0600, written whole) and the node exits with code 4. While it waits, the node neither drains nor holds an order, and its readings say `Waiting`. An order placed in the moment after it decided fails unstarted, saying so, and never runs. The service then starts it again, and it comes up on the new values over its environment.
- A `settings.json` that cannot be read or parsed, or whose values do not read, never stops the node: it logs a warning and starts from its environment alone, and the file is replaced at the next change it accepts. A name in the file the platform cannot set, or a pinned one, is ignored.

| Variable | Default | What it is |
|---|---|---|
| `WINDLET_NODE_MEMBER_DOOR` | (required) | The door the node joins. `http://` only on this machine's loopback, unless `WINDLET_NODE_MEMBER_CLEARTEXT=vpn`. |
| `WINDLET_NODE_MEMBER_ACCOUNT` | (required) | The account the node was registered on. The surface is `{WINDLET_NODE_MEMBER_DOOR}/api/best/tenants/{WINDLET_NODE_MEMBER_ACCOUNT}`. |
| `WINDLET_NODE_MEMBER_NODE` | (required) | The node's name as registered. |
| `WINDLET_NODE_MEMBER_NODE_KEY` | (one of the two) | The key the site showed once, sent as `X-Api-Key`. |
| `WINDLET_NODE_MEMBER_ONBOARDING_TOKEN` | (one of the two) | The one-time token of a fleet node's startup script: the node makes its own key and claims its onboarding with it. Both set refuse the start. |
| `WINDLET_NODE_MEMBER_READINGS_SECONDS` | `5` | How often the readings go, 1 to 60: the platform loses a node silent for 90 s. |
| `WINDLET_NODE_MEMBER_JOB_MEMORY` | half the host's memory, 1G at least; 16G when half is less and the host has 24 GiB or more. A fleet machine onboarded by the platform's startup script (onboard-node) is given its `MemTotal` in whole GiB less 8, 1G at least, since it runs nothing but the node | The host memory the node's jobs share, swap counted in and device memory apart, up to the host's total (`MemTotal` in `/proc/meminfo`); more is refused at start with that total to the MiB and the whole `G` to write instead. Under 16 GiB no order the platform sizes fits, and the node warns at start naming it. Each order's container holds its size's host memory floor (small 16 GiB, medium 24 GiB, large 28 GiB, xlarge 48 GiB), and the floors of the orders the node runs at once never add up past it. Told in the readings: the platform places an order only where it, less the floors of the node's running orders, still holds the order's. |
| `WINDLET_NODE_MEMBER_JOB_PIDS` | `4096` | The most tasks a job's container may hold, every thread counted as one, above zero and up to the host's `kernel.pid_max`. |
| `WINDLET_NODE_MEMBER_JOB_FILES` | `65536` | The most files a job's container may hold open at once, above zero and up to the host's `fs.nr_open`. |
| `WINDLET_NODE_MEMBER_CPUS` | half the host's cores | The most cores a job's container keeps busy at once, 1 to the host's. |
| `WINDLET_NODE_MEMBER_DISK_FLOOR` | `50G` | The least free on the disk where Docker keeps its images (its `DockerRootDir`) while an image the node downloads is pulled: read before the pull, every half second during it and once at its end. Under it, the engine is first asked to let go of what pulls given up left on its disk, and the room is read again; still under it, or when the room cannot be read before or as the pull starts, the order is refused with `JobFailed`. A pull it falls under midway is given up, and an image it made removed; what the pull downloaded is let go of once no other pull is under way. A reading that fails during the pull, or at its end, is skipped with a warning in the log and refuses nothing. `0` is no floor. |
| `WINDLET_NODE_MEMBER_IMAGE_BOUND` | `25G` | The most an order's image may take on that disk: the room its pull takes there, read as the floor is, and the layers' sizes Docker says it downloads, while it pulls, then its unpacked size, every layer counted, once pulled. Past it the pull is given up, or the image it made removed, and the order told `JobFailed`; an order whose image the engine already holds, an earlier order's or the owner's, is told the same when that image unpacks to more, and the image is never removed for it. `0` is no bound. |
| `WINDLET_NODE_MEMBER_PULL_BOUND` | `15m` | The longest the platform may take to give an order's pull credential for its resolve, the registry to say which image an order's reference names, and an image's pull to go without progress (each 1% of it, its unpacking counted); past any of them the order is told `JobFailed`, a pull given up. A slow link that keeps moving is no stall: a model image of several GB pulls to its end at 2 MB/s. |
| `WINDLET_NODE_MEMBER_JOB_NETWORK` | `off` | `on` offers orders a network: an order that asks may download over https from the sites its placement names, through a door beside it, and those downloads leave through this machine's connection and count against it. The check is on the name a job asks the door for: what it sends inside its https tunnel is its own, so a site sharing a listed site's address can be asked for there. Each door is a container of at most 256 MiB, outside `WINDLET_NODE_MEMBER_JOB_MEMORY`'s pool. The door's image, `gcr.io/distroless/cc-debian12` by its digest, is pulled at the first such order from that registry, whatever `WINDLET_NODE_MEMBER_REGISTRIES` says, within `WINDLET_NODE_MEMBER_PULL_BOUND` and outside `WINDLET_NODE_MEMBER_DISK_FLOOR` and `WINDLET_NODE_MEMBER_IMAGE_BOUND`; a machine that cannot reach it fails those orders with "the node could not open the order's network". Offered only on Docker 26 or later, which holds a network closed: below that the node warns at start and offers none. A value other than `on` or `off` is refused at start. It also offers orders a port, while the platform names a gateway in the readings' answer, over https or as `WINDLET_NODE_MEMBER_CLEARTEXT` allows, since the tunnel carries the node's key, and the tunnel to it is up: no port opens on this machine, and what callers send and what the job answers pass through its connection and count against it. |
| `WINDLET_NODE_MEMBER_PULL_LONGEST` | `6h` | The longest an image's pull may take however it moves, so a trickle does not hold the device for a day; past it the order is told `JobFailed`. The platform's pull token works for 6 hours, so a private image's pull ends by then even if this is longer. |
| `WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR` | `7d` | How long an image the node downloaded for an order stays on the engine for a next order of it, once its last order ends, at most `7d`, the longest renters are told; `0` removes it at once. Its room is given back sooner whenever anything needs it (see the numbered list below). |
| `WINDLET_NODE_MEMBER_REGISTRIES` | `docker.io,ghcr.io,nvcr.io` | The registries an order's image may come from besides the door's own, split by commas: the default's, fewer or more, as the host owner chooses. `WINDLET_NODE_MEMBER_DOOR_REGISTRY`, the door's own registry, where an account keeps its private images, is always allowed, whatever the list names: the node pulls an image of an order placed on it from there with a credential the platform gives for that order's repository alone. `index.docker.io` and `registry-1.docker.io` count as `docker.io`; name a registry without its scheme's default port (`ghcr.io`, not `ghcr.io:443`, which Docker reads as another registry, and the node warns at start). An entry that is `localhost` or a local address refuses the start, naming it, since nothing is ever pulled from one. `*`, alone, allows any registry, and the node warns at start: a renter's own registry then sees the host's public address, and can make the host's Docker send requests to the host's loopback, its network or its cloud metadata address, through its login, a redirect or a name that changes its answer, which the node's address check cannot see. |
| `WINDLET_NODE_MEMBER_DOOR_REGISTRY` | (unset) | The door's own registry, where an account keeps its private images, as `registry.door.example`: always allowed, whatever `WINDLET_NODE_MEMBER_REGISTRIES` names, and pulled from with a credential the door gives for that order's repository alone. A value with a `/`, a comma or a space, or one that is `localhost` or a local address, from which nothing is ever pulled, refuses the start, naming it. |
| `WINDLET_NODE_MEMBER_STORE` | (unset) | The account's own store the node may write outputs and landed files to, its kind first: `s3:https://<endpoint>/<bucket>[/<prefix>]?region=<region>` (`us-east-1` when left out) or `azure-blob:https://<account>.blob.core.windows.net/<container>[/<prefix>]` (`http://` only as `WINDLET_NODE_MEMBER_CLEARTEXT` allows): the node writes an output or a landed file there, and reads an input from it, only when its door names this same store and a key under its prefix; otherwise the output fails and a landed file stays on the order's disk, the job's logs saying "not stored: the node holds no key for the store its door named for it". Set with the two below, or none of the three. |
| `WINDLET_NODE_MEMBER_STORE_KEY_ID` | (unset) | Who the store's key is: an S3 access key id, or an Azure storage account's name. |
| `WINDLET_NODE_MEMBER_STORE_KEY` | (unset) | The store's key: an S3 secret access key, or an Azure account key. Read at start, never sent, kept or logged. |
| `WINDLET_NODE_MEMBER_LOG_BOUND` | `16M` | The most of a run's output (its standard output and error) the node sends the platform; past it the rest is dropped and counted. `0` sends none. |
| `WINDLET_NODE_MEMBER_UPDATE_CHECK` | `on` | Whether the node checks for a newer build: a minute after it starts and every 6 hours it reads `latest` from `WINDLET_NODE_MEMBER_RELEASES`, and when that names another build than its own it logs a warning naming both and how to upgrade it by hand, once for each build `latest` names; quiet while its account upgrades it on its own ([Upgrades on their own](#upgrades-on-their-own)), which this setting does not touch. `off` stops the check; a node that knows no commit it was built from makes none. |
| `WINDLET_NODE_MEMBER_UPGRADES` | `door` | Whether the node upgrades itself: `door` follows its door, upgrading when its account upgrades its nodes automatically ([Upgrades on their own](#upgrades-on-their-own)); `manual` keeps it on its build whatever the door says. The door cannot change it. |
| `WINDLET_NODE_MEMBER_RELEASES` | (unset) | Where the node's builds are released; unset, the node checks for no newer build. Set, it is `https://`, or `http://` on this machine's loopback (or any host with `WINDLET_NODE_MEMBER_CLEARTEXT=vpn`). Only `latest` is read from it, with no key, through 3 redirects at most, each held to the same rule; read only while `WINDLET_NODE_MEMBER_UPDATE_CHECK` is on, and refused at start then when it is neither. |
| `WINDLET_NODE_MEMBER_RUNTIMES` | `on` | `off` stops the node keeping the runtimes the platform names (`get-runtimes`), so an order whose image is built on one downloads the runtime too. |
| `WINDLET_NODE_MEMBER_DISK_HELPER` | `/run/windlet-node-disk.sock` | The socket of windlet-node's disk helper (`windlet-node-disk`, installed with the node), which makes, releases and removes each order's disk; the node itself never mounts. The directory the disks are in, and the helper's largest disk and most disks, are what the helper says, never a setting of the node. A path that is not absolute refuses the start; a helper that does not answer leaves the node making no disk, said in its log at start. |
| `WINDLET_NODE_MEMBER_BUSY` | `on` | `off` stops watching the owner's own use of the card. |
| `WINDLET_NODE_MEMBER_BUSY_MEMORY` | `2G` | More device memory than this in processes not the node's... |
| `WINDLET_NODE_MEMBER_BUSY_UTILISATION` | `30` | ...or more than this share of the card's compute, in percent... |
| `WINDLET_NODE_MEMBER_BUSY_AFTER` | `30s` | ...for this long makes the card busy. |
| `WINDLET_NODE_MEMBER_FREE_AFTER` | `5m` | Under both for this long frees it. |
| `WINDLET_NODE_MEMBER_DATA` | `~/.windlet-node-member` | Where the node keeps its records of the orders it runs, `runs/<order id>.json`, or `runs/<SHA-256 of the order id>.json` for an id that is not 1 to 128 letters, digits, `-` and `_` (a record an earlier node named by the id's hex is still read, and renamed when next written) (the node's name, the SHA-256 of the account id, the order, the container, the device, the image, whether the node downloaded it, the host memory its container holds, which a record without it counts as all of `WINDLET_NODE_MEMBER_JOB_MEMORY`, and for an order with a disk its size, when its output's upload began, the order's end fact, kept until the output is stored or failed, and whether its disk is being removed; never the key or the account). Beside them, `kept.json`, the runtimes the node downloaded to keep. `left.json` holds the digests waiting for a next order, with when each was left and the room it took (see the numbered list below). `settings.json` holds what the platform set for this node, name to text, mode 0600 ([Settings](#settings)); the node never takes `WINDLET_NODE_MEMBER_DATA` itself from it. Made 0700 when it is not there; one that is there is never changed and must belong to the user running the node and be 0700, else the node refuses to start naming it. A link to a directory is followed, and the directory it names is held to the same. Locked by one node at a time. |
| `WINDLET_NODE_MEMBER_CLEARTEXT` | (unset) | `vpn` lets an `http://` platform off loopback be reached, when a VPN already encrypts every hop. The urls the door hands the node (an input's, an output's or a landed file's, and the gateway's) are held to public addresses besides, unless the door itself is at a private one, on this machine or its LAN: a name is reached only at a public address it resolves to, and a refused one is told as "not https to a public address". While they are held to public addresses, those urls are reached directly, never through a proxy the node's environment names (`HTTPS_PROXY` and the like), which would look the name up itself. Whether a url is `http://` to this machine's loopback is read as the HTTP client reads it, so no spelling of another host passes for loopback. The node's own store, `WINDLET_NODE_MEMBER_STORE`, is the owner's choice, not the door's, and is reached at whatever address it names. |
| `WINDLET_NODE_MEMBER_PINNED` | (unset) | The settings the platform may not change, split by commas, from the eighteen it can set: each stays the machine's own. A name outside them refuses the start, naming it, but `WINDLET_NODE_MEMBER_SPEED_TEST`, a setting the node no longer has, is passed over. |
| `RUST_LOG` | `info` | The log's filter. |

## What it tells the platform

**Readings**, every `WINDLET_NODE_MEMBER_READINGS_SECONDS`, through `report-readings`: the commit the node was built from (`Build`, its full sha, read from `WINDLET_NODE_MEMBER_BUILD` when the build sets it, which must then be that full lowercase sha or the build fails, else from the git checkout it is built in, and left out when neither names one), the driver's version and each device in
windlet-node's device shape (`id`, `vendor`, `name`, `memory`, `compute`, `temperature_c`, `power_w`, `utilisation_pct`,
`energy_j`, `slicing`, `availability`), with the `isolation` the container engine gives a job beside it; a card split
with MIG is told as its instances, each `slicing: mig`, and never as the card. Beside the devices goes the host memory
the node's jobs share (`HostMemoryBytes`, its `WINDLET_NODE_MEMBER_JOB_MEMORY`): the platform places on it an order only while that, less
the floors of the orders it runs, still holds the order's floor; and its link, which only the platform's administrators read and which gates nothing:
the nominal speed of the interface its default route leaves by (`LinkMbps`, from Linux's
`/sys/class/net/<interface>/speed`, left out where the system does not say). Its free disk goes with every reading
(`FreeDiskBytes`: 0 on a node that makes no disk, so the platform places no order with a disk on it; where the disk helper answers, the room it keeps for disks, read in the helper's directory and not under `WINDLET_NODE_MEMBER_DATA`,
plus the bytes of the disks the node holds for its orders (made and not yet removed) for as long as the platform still counts them (until the order's `JobFailed` is taken, or its `OutputsStored` or `OutputFailed` is heard on the stream, whether or not the helper has removed the disk yet), since the platform takes the disks of the orders the node
keeps off it itself; else what the file system says is free to a user under `WINDLET_NODE_MEMBER_DATA`; either way the room read less 1 GiB, so an order asking all of it still fits once the host's logs have written a little more; read each time, never computed, in a call of its
own bounded as the others are, so a file system that answers late costs the reading its `FreeDiskBytes` and never the reading), so placement
can hold an order's disk against it; the helper's bounds (its largest disk and most disks) are not told, and the node refuses an order past them itself. The room left for images goes with every reading too (`ImageRoomBytes`: the free space on the disk the engine pulls to, less `WINDLET_NODE_MEMBER_DISK_FLOOR`, which may be another disk than `FreeDiskBytes`', left out when the engine does not say; after three such readings in a row the node asks again only ten minutes later, since the engine's answer may warn: told, and placement is not held to it, since a node pulls nothing for an image its engine holds), and a pull given up for its bound or the floor logs how much less that disk has free than before it, which other pulls and jobs may share. Its image
bound goes with every reading too (`ImageBoundBytes`, its `WINDLET_NODE_MEMBER_IMAGE_BOUND`, left out when it is `0`, no bound, or past `1024T`, which the platform reads as none), so the platform
never places on it an order whose image's layers, as its registry holds them, are already past it. `JobNetwork: true` goes with every reading of a node that offers a network, its `WINDLET_NODE_MEMBER_JOB_NETWORK` on an engine that holds one closed, and the platform places an order that asked for one on no other. `JobPort: true` goes with a reading only while the tunnel to the gateway is up, and an order that asked for a port goes to no other; an older node sends neither and is given neither. `JobLand: true` goes with every reading of a node that makes disks, and the platform places an order that asked to land its results on no other. While it drains to
upgrade itself, `Draining: true` goes with every reading, and the platform places nothing on it ([Upgrades on their own](#upgrades-on-their-own)). Every reading says what it runs on (`Settings`, [Settings](#settings)): `Values`, each setting the platform can set as the node runs on it now, an integer (bytes, seconds, flags 1 or 0, counts, percent; an image bound of none and images kept for none read 0; `WINDLET_NODE_MEMBER_JOB_NETWORK` is the setting, and `JobNetwork` whether it is offered; the `WINDLET_NODE_MEMBER_BUSY_*` thresholds and `WINDLET_NODE_MEMBER_FREE_AFTER` left out while `WINDLET_NODE_MEMBER_BUSY` is off), `Pinned`, the names of `WINDLET_NODE_MEMBER_PINNED`, `Refused`, each `Name` with the `Why` of its refusal in at most 500 characters, and `Waiting`, true while a change it accepted has not been applied yet. Every
reading names the node's contract with the platform, `Contract: 3` (the settings, the facts' source and the tunnel named as here; 2 named them for a door of its own): the platform serves the current contract and
the one before, and holds a node below, counting it up and placing nothing on it; its answer's `held` says why, and the
node logs that once, and once more when the platform serves it again. The first
accepted readings bring the node up on the platform.

A refused or unanswered report is logged, with the first 2000 characters of the refusal, of which no more than 8 KiB is ever read, and the next goes at its
time; every call is bounded, so one slow answer never silences the node. No call follows a redirect, so the key goes
to `WINDLET_NODE_MEMBER_DOOR` and nowhere else.

**The runtimes it keeps.** As it starts, beside its first readings and without holding back any order, the node asks `get-runtimes`
which runtimes every node keeps: images that stacks, and accounts' own images, are built on (`get-runtimes` tells the
accounts' agents to build on them). For each one it does not hold, it asks `get-pull-credential` with `runtime=` for a
token that pulls that runtime's repository alone, and pulls the image by its digest, held to `WINDLET_NODE_MEMBER_DISK_FLOOR`,
`WINDLET_NODE_MEMBER_IMAGE_BOUND`, `WINDLET_NODE_MEMBER_PULL_BOUND` and `WINDLET_NODE_MEMBER_PULL_LONGEST` as an order's image is. It keeps the image: an order
whose image is built on it then downloads only the layers built on it, and removing the image an order downloaded
leaves the runtime's layers. `WINDLET_NODE_MEMBER_DATA/kept.json` records each runtime the node downloaded, written
before its pull begins. A runtime it downloaded that the platform no longer names is removed at the next start, by its
digest (and tried again at the start after, if the engine would not), only once the platform's answer lists the
runtimes in full: a platform that does not answer, or answers what cannot be read, removes nothing. One the host held
before is never removed, and neither is a runtime it keeps when an order whose image it is ends. A runtime named by no digest, on a registry that is not a public address, that
the platform gives no pull of, or whose pull fails is logged and not kept, and the start goes on; a pull that failed is
tried again at the next start. An image waiting for a next order (see `WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR`) that the platform names a runtime is neither removed nor counted as room until the node has come to that runtime in this list: then it is recorded as kept, or, given up on, stays an image waiting like any other, as does one an order of that runtime downloads. `WINDLET_NODE_MEMBER_RUNTIMES=off` keeps none and removes those the node downloaded, on a host that
cannot spare the disk (the llama.cpp runtime is about 6 GB unpacked).

**Slowing down, and a refused key.** A call the platform answers with 429 waits as long as its `Retry-After` says in
seconds, a minute at most and never less than the first wait below, or else a wait that doubles each time, a minute
at most: the readings from twice their period, counted from the tick that was answered, the stream from a second, the
facts from two seconds. A 401 to any call means the node's key is no longer
valid, and no retry mends that: the node logs it once, sends nothing more, stops every container it runs without
telling their ends (their records are kept, so a start with a new key tells each `JobFailed`), and exits with status
3. Register the node again on the site for a new key before it is started again.

**Busy**: the owner's own use of the card, read every readings tick. The processes the driver lists on each card,
less the node's own containers' processes, are measured against windlet-node's rule: holding more than
`WINDLET_NODE_MEMBER_BUSY_MEMORY` of it or more than `WINDLET_NODE_MEMBER_BUSY_UTILISATION` of its compute for `WINDLET_NODE_MEMBER_BUSY_AFTER` makes the
card busy; `WINDLET_NODE_MEMBER_FREE_AFTER` under both frees it. The amdgpu driver lists no processes, so an AMD card's owner use is
not read and an AMD card is never told busy: its owner keeps it off the node by closing the node. A busy card is told as `availability: { "state": "busy" }` in the
readings, and the platform places nothing on it; what runs on it runs on. A card split with MIG is a data-centre card
no owner sits at: the driver's processes are not read on it, and its instances are never busy. The owner's use is never
a fact and never a log line: nothing the node sends or logs says which process, or when.

**The stream**: `GET {surface}/events/stream` with the key, held open; `Last-Event-ID` on every reconnect, a second
after any drop, or later on a 429 as above (a stream silent for 45 s, keepalives included, counts as dropped, and so does a line or an event past 1 MiB, which the node reads no further, so whatever the platform sends the node's memory stays bounded). What the node acts on:

- `JobPlaced` whose `data.peer` is this node's name: the order runs (below). A placement heard again runs once: the
  node keeps the ids of the last 10,000 orders placed on it, as many events as the platform's log holds for an
  account, so an older placement can no longer be read again.
- `JobStopping` for an order this node runs: its container is stopped and `JobStopped` is told with the reason.
- `JobFinished`, `JobFailed` or `JobStopped` from the platform for an order this node still runs (a stop never
  confirmed, the node lost, a deadline): its container is stopped, and nothing more is told.
- Everything else, the node's own facts heard back and anything about an order it never heard placed, is passed over.

**A run**, one per order, at most one per device: a placement on a device that already runs an order of this node is
refused with `JobFailed`, and the running one goes on. So is a placement whose image is not an image reference as
Docker reads one (a registry if any, a path of lower-case components, a tag and a digest if any), before the engine
sees it. So is an image from a registry off `WINDLET_NODE_MEMBER_REGISTRIES` (unless it is `*`), read as Docker reads it
(`ubuntu`, `library/ubuntu` and `user/repo` are `docker.io`'s; the first part of the path names a registry only when
it holds a `.` or a `:` or is `localhost`), and, whatever the setting, an image whose registry is `localhost` or an
address that is loopback, private, link-local, unspecified or shared (`127.0.0.0/8`, `10.0.0.0/8`, `172.16.0.0/12`,
`192.168.0.0/16`, `169.254.0.0/16`, `100.64.0.0/10`, `0.0.0.0/8`, `::1`, `::`, `fc00::/7`, `fe80::/10`, and the IPv4
ones mapped into IPv6). The registry's name (`registry-1.docker.io` for `docker.io`) is then resolved before anything
else is asked of the engine, and one resolving to a local address, or not at all, is refused too, nothing pulled. The
list is the control: a registry can still send Docker on to a local address through its login, a redirect, or a name
that changes its answer after the node's lookup, none of which the node sees, so the address check is a second wall
and only registries the host owner trusts belong on the list.

1. The order's image is resolved at its registry, for every order, one already pinned by digest too. When the
   registry does not serve it without a credential, the node asks the platform for the order's pull credential
   (`get-pull-credential`): for an image in an account's own namespace on the platform's registry, a token pulling
   that one repository, which travels with a second resolve and, asked once more (the first when that ask is not answered at once), with the pull, to that registry alone,
   and never reaches the log; for any other image none, and the order ends as below. An answer the platform cannot
   give yet (a 5xx, a 429, no answer) is asked for again within `WINDLET_NODE_MEMBER_PULL_BOUND`, at least
   two seconds apart; one it still cannot give then, or an order it says is not on the node, ends the order as
   below. An image its registry serves without one is never asked for. In the resolve, Docker
   asks the registry which image the reference names now and pulls nothing, and the node keeps that image's digest
   (`name@sha256:...`). So whether an image may run is the registry's answer and never the host's: an image only the
   host holds (a local build) or one the registry will not serve the node (a private one it has no credential for) is refused with `JobFailed`
   and the reason of a name that does not exist, with no pull and the same facts, so an order learns nothing of
   those. When the engine already holds that digest under that repository, nothing is pulled, and an order whose image unpacks
   to more than `WINDLET_NODE_MEMBER_IMAGE_BOUND` is told `JobFailed` as a pulled one is, the image left as it was; otherwise the digest is
   pulled, which makes no tag. `ImagePulling` is told once, as the pull begins (at once when nothing is pulled), then `ImagePulled`
   once the image is there, and how far the pull is goes with the readings alone: while it goes each `report-readings`
   names the order in `Pulling` (`Order`, `Phase`, `downloading` or `unpacking` once every layer is downloaded, `Bytes`
   and `TotalBytes` of its layers' download as the engine reports them, `TotalFinal` once every layer listed has said its
   size, `ProgressPct` of the download and the unpacking, 99 at most, and `BytesPerSecond` since the last reading, null
   while it unpacks), told on the account's stream as `PullProgress`, never kept. From there until the job starts, its
   inputs' fetch aside, each names it in `Starting` (`Order`, `Step`: `disk`, `network` or `container`, and the step's
   `Seconds`), told as `JobStarting` the same way, and
   the container runs that digest; the facts name the image as the order did. What an order can learn from them, and
   from how long they take, is only whether the machine it was placed on, which it is not told of, already held a public image at the registry's current digest, an earlier order's included, and never whose. An order never makes, moves or removes a
   tag on the host: a tag the owner holds at an older image stays on it, and a tag the owner pulls while an order
   runs stays after it. Only a digest the node had to download is ever removed from the engine, by that digest alone;
   one the host held before is left as it was, and a tag on the same image stays. Once the last order of the node that runs a digest it downloaded ends,
   the digest waits for a next order, written in `WINDLET_NODE_MEMBER_DATA/left.json` so a restart keeps it, and that order
   downloads nothing: its registry is still asked, with that order's own credential, so an account runs what it may
   pull and nothing else. It is removed, oldest first, when it has waited `WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR`, when the engine's disk falls under
   `WINDLET_NODE_MEMBER_DISK_FLOOR`, before a pull while the disk has less free than `WINDLET_NODE_MEMBER_DISK_FLOOR` and `WINDLET_NODE_MEMBER_IMAGE_BOUND` together (with no bound set, before every pull; nothing says how much a pull will take, so a small image's pull lets go of a large one under that line, and an order of the same image never does), and before an order's
   disk that would not fit beside it. While no order runs on the node, whose image could share its layers, `FreeDiskBytes` and `ImageRoomBytes` count the room it took, read across its pull, as free, so it never costs a size its place on the menu (`ImageRoomBytes` alone where the disk helper's directory and the engine's images share one file system: that room is the next pull's, which an order's disk never has, Windlet.Ui#14); a pull that ran beside another pull or another order counts nothing, since it cannot tell its own bytes, and no pull counts past `WINDLET_NODE_MEMBER_IMAGE_BOUND`. One the engine no longer holds, an owner's prune say, or that has become a runtime the node keeps, is forgotten within a reading's time. One that cannot be removed, a container of the owner's on it say, is said once in the log, counts as no room, is tried again at every reading's time, and the next is taken. A `left.json` that cannot be read is said in the log at start, and the images it named stay on the engine until the owner removes them.
   The order's record keeps the digest and says the node downloaded it before the pull begins, so
   an image whose order ended while the node was down is removed at its next start, once that order is ended; a
   record an earlier version of the node wrote names its image by tag alone, and that image is left on the engine,
   said in the log, since removing a tag could take one its owner holds. Before and throughout a pull that
   downloads, Docker's disk must have `WINDLET_NODE_MEMBER_DISK_FLOOR` free, a pull may take `WINDLET_NODE_MEMBER_IMAGE_BOUND` of it at most
   and its image unpack to no more, and every pull must move within `WINDLET_NODE_MEMBER_PULL_BOUND` and end within
   `WINDLET_NODE_MEMBER_PULL_LONGEST`, and the registry must answer within `WINDLET_NODE_MEMBER_PULL_BOUND`; else the order is told `JobFailed` and the device is free again.
2. For a placement that names a network, a closed network of the order's (internal, no gateway on the host) and a door on it: this binary itself, read-only in a pinned image that holds little else, run as `windlet-node member proxy`, with the placement's sites. It listens on the closed network alone, takes CONNECT to a listed host on 443 and nothing else, refuses a name with any address that is not public (one is enough), and dials the address it checked. It names no destination in any log. It stops and goes with its network when the order ends, and a node restarted over one removes them. A placement that names a network and reaches a node that does not offer one is told `JobFailed`, for a node's own reason, and placed again.
   The container: the image, the order's `args`, the one device by its id, no port, and for an order whose placement names a `disk_bytes` its `/input` (read-only, the disk's `in/`), `/output` (writable, its `out/`) and `/work` (writable, its `work/`, a scratch directory deleted with the disk and never packed) on the order's disk, otherwise no mount, in the closed box. An order with a network is on that closed network alone, with the four proxy variables at the door and `NO_PROXY` for its own addresses, and has `/work` as its `HOME`. An order that lands also has `/land` (writable, its disk's `land/`, see What a job lands); everything else below holds. An order with a `port` is behind the same door and has `/work` as its `HOME` too; with no `sites` it has no proxy variables, since the door has nowhere to take it. The door publishes its relay, 8889, on `127.77.0.1` alone, a loopback address of the host's that the node's firewall lets the node's user alone reach.
A stream from the gateway starts with the order's id; the node looks up that order's door, dials the relay, names the job by its short container id and is told one byte once the door has reached the job's port, and from there bytes are copied both ways. The door takes only that job's id, refuses a connection that arrives on its closed network, so a job never reaches the relay, and dials only the port the placement named, never one a caller says. The relay asks no token: the host's Docker already reads a consumer job's traffic, so a token would stop no one who could reach the loopback port. `JobListening` is told once, the first time the door reaches the port; a job that never listens is told nothing and simply runs. The box:
   (windlet-node's `Confinement::default()`: no network, a read-only root with a small `/tmp`, and a volume the image
   declares as small and private, every capability dropped, no new privileges, the engine's seccomp and AppArmor
   profiles, `WINDLET_NODE_MEMBER_JOB_PIDS` processes, `WINDLET_NODE_MEMBER_JOB_FILES` open files, no core dump, `WINDLET_NODE_MEMBER_CPUS` of the host's cores, the driver's compute
   and utility capabilities alone, run as uid 65534 and gid 65534 (`nobody`) whatever user the image names and
   whatever Docker's settings, with `/tmp` as its `HOME` and its working directory read-only like the rest of the root, and the order's host memory: its placement's `host_memory_bytes`, the size's floor, or for
   a placement naming none 4 GiB, or `WINDLET_NODE_MEMBER_JOB_MEMORY` when that is less). A placement whose host memory is more than
   `WINDLET_NODE_MEMBER_JOB_MEMORY`, or does not fit in what the node's running orders leave of it, is told `JobFailed` before
   anything is pulled. An order's record keeps its host memory, so an order an earlier run of the node left unstopped
   holds what its record says until it stops, and all of `WINDLET_NODE_MEMBER_JOB_MEMORY` when its record is older and says none.
3. `JobStarted` with `image`, `boxed: true` and `host_memory_bytes`, what its container holds at most; the platform knows the device from its placement.
4. Its end: `JobFinished` with `exit_code` whatever the code (a job that ran to its end finished, and the code says
   how); `JobFailed` with a `reason` when it ran out of host memory or the engine says it failed; `JobStopped` with the
   platform's reason when the platform asked. A pull or a start that fails is `JobFailed`. A `reason` the node gives
   is always one of its own fixed phrases, never the engine's words: an image not found, refused by its registry or
   whose registry could not be reached (one phrase for all three), a registry off the list its owner set, a registry on a
   local address, an image larger than the node allows, no room
   for it, a pull that made no progress within `WINDLET_NODE_MEMBER_PULL_BOUND`, a pull still going at `WINDLET_NODE_MEMBER_PULL_LONGEST`, the engine failed or refused the container, the
   device not available, the container failed, the node stopped or restarted, its inputs not fetched, its inputs needing more disk than the node has free, no room on the node for its disk, the node unable to make its disk, this node not offering the network its placement named, the node unable to open the order's network, this node not landing an order's results as its placement asked, its placement naming a network with no sites or no disk. The engine's words go to the log alone,
   with the device's id replaced by "the device".

**An order's disk, inputs and output**. A placement that names `disk_bytes` gets a disk of that size, made by
the disk helper (`windlet-node-disk`, reached at `WINDLET_NODE_MEMBER_DISK_HELPER`, through the runtime's `make_disk`: a fixed-size ext4 file
system on a loop device, `in/` the node's to fill, `out/` and `work/` the job's to write, in the directory the helper names), so a job that
fills it fills its own disk and never the host's. They share the one size, with `land/` when the order lands and nothing set aside for any of them: a `/work` that fills the disk fails the job's own writes to `/output`. A node whose helper does not answer, an order whose disk is past the helper's
largest or when it keeps as many disks as it allows, ends such an order `JobFailed`, "the node could not make the order's disk".
After `ImagePulled` and before the container starts:

- The disk is made (a stop that comes while it is being made lets the make finish and then removes the disk, so none is orphaned), the room the runtime reports for disks checked first (never the file system under `WINDLET_NODE_MEMBER_DATA`, where the runtime reports one): an order whose `disk_bytes` is more than the room the runtime reads, with what was left let go of, ends `JobFailed`, "the node has no room for the order's disk"; one
  whose inputs of known size add up to more than `disk_bytes`, ends `JobFailed`, "its inputs need more disk than the node has free".
- `get-job-inputs` (`order=`) names each input: `key`, `bytes`, `url` and `unpack`; an input in the account's own store names
  `store` (its `url` and `key`) instead of a `url`, and `bytes` only when the door knows its size. The node signs that one GET
  itself for an hour with the store's key (a presigned GET on S3, a read-only SAS on Azure), so the input's bytes and the key
  never pass through the door. Every such input is checked before any is fetched: a store the node holds no key for, or a
  key outside its prefix, ends the order `JobFailed`, "its inputs were not fetched: input <n> of <m>: the node holds no key
  for the store its door named for it", with nothing read. An input of unknown size is bounded by the order's disk as it is
  written. A store input the store refuses (403) is not asked again of the door, which signed nothing: it ends the order with
  "input N of M (in the team's own store): the team's own store refused the node's signed read: check that the node's store
  key may read under the store's prefix, and the machine's clock". The platform's answer is asked again
  as the pull credential's is, within `WINDLET_NODE_MEMBER_PULL_BOUND`. Each input is fetched over its url, which never carries the
  node's key and is never followed through a redirect, into `/input/<key>` (files 0644, directories 0755), and its size
  checked against the recorded `bytes` when the door recorded them: more or fewer is a failure. An input with `unpack` is an earlier order's
  archive (`orders/<order>/output.tar`, or `output.tar.gz` from an older node, taken for gzip when its first bytes are 0x1f 0x8b and no tar header, its `ustar` at byte 257, follows) and is unpacked into `/input/orders/<order>/` while it streams, by an
  unpacker that takes regular files and directories only, a name as the bytes it is (a name that is not text packed by the node unpacks again): an entry with `..`, a leading `/`, a link, a hard link, a
  device, a FIFO or any other kind, a path through a link, or a file already there is refused; entries are bounded at 100,000
  and bytes by the order's disk. A url works for `storage.url_seconds` and a download that has begun is not cut off, so
  an input whose url the store refuses (403) is fetched again with a new one from `get-job-inputs`, the inputs already
  fetched staying; refused again, it fails. The first failure ends the order `JobFailed`, "its inputs were not fetched:
  input N of M (B bytes): ..." (for an input of unknown size, "(in the team's own store)") with what the store answered and what to do, naming no object, since a reason reaches the
  admin feed, before `JobStarted`, and the disk is removed. While it fetches, each `report-readings` names the order in
  `Fetching` (`Objects`, `ObjectsFetched`, `Bytes`, `TotalBytes`, null when an input's size is not known), told on the account's stream as `InputsFetching`, never kept.
- `InputsFetched` (`objects`, `bytes`, `seconds`) is told, then the container starts.

After `JobFinished`, `JobStopped` or a `JobFailed` that says `output_follows`, for an order that told `JobStarted` (and for one the platform ended `JobFinished` or `JobStopped` while the
node still ran it), the node has the runtime release what the job left under `out/` to its own user (a release that fails
fails the output, "the store refused its output"), adds read to its files and read and search to its directories, then packs the regular files of `/output` (links, devices and anything not a regular file left out) as one
plain tar, `output.tar`, uncompressed so that each file's data lies whole at its own offset and one file is read from the store alone by a byte range, an empty `/output` as an empty archive, and uploads it. Its record is rewritten, with the end fact, to say it is
uploading, before the end is told. `begin-job-output` (`Order`, `Archive: "output.tar"`), which the node asks again after a wait (doubling to a minute) until the output's window ends when the platform cannot answer (no answer, a 5xx, a 429), and for `WINDLET_NODE_MEMBER_PULL_BOUND` at most when it refuses (a 4xx, since it may not have recorded the end yet), then ending with `fail-job-output`, "the store refused its output", answers, in the 201's `answer`, the upload and its `part_bytes`; the archive is
cut into parts of that size and for each, only when it is full, `get-job-output-part` (`order=`, `part=`) answers
one presigned PUT, used to the end of the part and never refreshed mid-part (a part that fails is tried again with a
new url, three times at most); one part is packed ahead of the one uploading. `complete-job-output` (`Order`, `Parts`
with each `ETag`, at most 1,000 `Files` each with a path of 256 bytes at most and the `Offset` of its data in the archive, a longer path being packed but left out of the listing with `FilesTruncated` set, `Seconds`) ends it. An archive past `disk_bytes` ends it with
`fail-job-output`, "its output was larger than its disk"; a part the store refuses, "the store refused its output"; an upload
not done within `storage.output_seconds` of the end (7,200 s, or the `output_seconds` the answer of `begin-job-output`
carries), "its output was not uploaded within storage.output_seconds". The node never tells `OutputsStored` or `OutputFailed`
itself, and the run's end fact stands either way. The order's disk and record are removed once the output is stored or
failed (the record first marked as being removed, and kept until the helper says the disk is gone: a removal it refuses or does not answer is asked again after a wait that doubles to a minute, and a restart finishes it without telling or uploading anything), never for an order whose `JobFailed` does not say `output_follows` or that was stopped before it started (no output). A job's failure on a node that lives on says it (out of host memory, a container the engine says failed, an end missed in the engine's events, on an order with a disk); the node stopping or restarted and the engine gone do not, and a lost node tells nothing. A node stopped mid-upload keeps both.

An account may keep its outputs in its own store, out of the door's reach: an S3-compatible bucket or an Azure Blob container.
Then `begin-job-output` answers `store`, its `url` (as `WINDLET_NODE_MEMBER_STORE` is written, its kind first) and the `key` to
write, with `part_bytes`, instead of an upload. The node writes there only when it holds the key to that same store, named on
the machine by `WINDLET_NODE_MEMBER_STORE` with `WINDLET_NODE_MEMBER_STORE_KEY_ID` and `WINDLET_NODE_MEMBER_STORE_KEY`, and the key lies
under the store's prefix; any other store or key fails the output, "the node holds no key for the store its door named for the
output", and nothing is written. Either kind is written the same way, in parts committed as one object, each request a URL the
node signs itself for an hour and each part tried three times; the kind only names the steps:

| Step | `s3` | `azure-blob` |
| --- | --- | --- |
| open | a multipart upload | none: blocks are sent straight away |
| each part | a part, signed with AWS Signature Version 4 | a block (Put Block), signed with a service SAS made from the account key |
| commit | CompleteMultipartUpload with the parts' ETags | Put Block List |
| abort what it could not finish | AbortMultipartUpload | none: Azure discards blocks never committed |
| least part | 5 MiB, whatever the door answers | none |

Then it sends `complete-job-output` with `Store: "own"`, the archive's `Bytes` and `Sha256` and the same `Files`,
`FilesTruncated` and `Seconds`, and no `Parts`. An S3 upload the node could not finish (a part refused three times, a commit
refused, the output's window ended) is aborted, one opened as the window ends included, and the failure is told within 30
seconds of the abort (sooner where the transfer stall is shorter). One whose opening the node never heard back from, or one a
node stopped mid-upload, stays until a lifecycle rule of the bucket aborts incomplete multipart uploads, which is worth setting
on it. The key is never sent anywhere, kept in the node's settings or written to its log.

At its start the node removes every disk of an order it has no record of, and for a record of an upload within its
window, begins it again (`begin-job-output` again, the end fact told again with its first id); one past the window is
left to the platform and its disk removed. A record of a run still fetching or running ends as any other, `JobFailed`
"the node that ran it was restarted", and its disk is removed.

Stopping the node (Ctrl+C, SIGTERM, SIGHUP) stops every container it runs and tells each order `JobFailed`, its reason that
the node was stopped by its owner; it waits for those stops as long as one stop's bound and five seconds more.

A terminal fact for a container the node stops (`JobStopped` when asked, `JobFailed` when the node stops, it ran out of
memory or the engine went quiet) is told only once the stop succeeded or the engine says the container is gone. A stop
that fails or passes its bound is logged and tried again after a wait that doubles from five seconds to a minute;
until one works the order keeps its device (a placement on it is refused with `JobFailed`, "its device is still held
by an order that did not stop"), its container's processes count as the node's own, nothing is told and the record is
kept. The platform ends a stop it asked for after its own grace; a node stopped meanwhile leaves the record for its
next start. A container that exited on its own needs no stop.

**Facts** are CloudEvents: `specversion` 1.0, an `id` minted once per fact and kept, `source` `windlet-node-member/{name}`,
`type`, `time`, `correlationid` the order's id, and `data` with `job` and `order` (both the order's id) and `peer`
(the node's name) beside what each fact says. They go through `report-facts` in the order they happened, an order's
facts in one batch where they are ready together. A batch the platform did not answer, or answered with a 5xx or a
408, goes again after a wait that doubles from two seconds to thirty (on a 429, as above), for as long as it takes, the same facts with the
same ids (the platform drops a fact it already has, and accepts and drops one for an order that has ended); the facts
after it wait, so they are told in order. A batch refused with any other 4xx is logged with the refusal and dropped;
the record of an order whose end was in it goes only on a 400, 409, 410 or 422. Nothing about an order is told before its
`JobPlaced` was heard, with one exception: the `JobFailed` told at start for an order an earlier run of the node heard,
from its record.

**A job's output** goes through `report-logs`: from its container's start the node follows what it writes (windlet-node's
`Runtime::follow`, from its first byte, asked the moment the engine answers the start and before anything else, since
the engine removes an exited container nobody follows) and, every two seconds, sends what came as pieces numbered from 0 per order
(`Seq`), each with its stream (`out` or `err`), the time the node read it and the bytes dropped so far; a run's end is
one last piece (`Last`). A line ends at `\n` only (a `\r` stays in its line, sent as it is). Whole lines go as they are; a line still open is sent at the next tick, a character split
between two writes kept whole, a byte that is not UTF-8 sent as U+FFFD; a line past 16 KiB is cut there and marked, and past `WINDLET_NODE_MEMBER_LOG_BOUND` the rest of the
run's output is dropped, said once in the output and counted. A report holds 64 orders and 512 pieces each at most,
under 192 KiB. One the platform did not take goes again, the same pieces with the same numbers, at the next tick, or
after the wait it asked for when it said to slow down (a minute at most); one it refused goes again order by order, and
only the order it refuses is logged and dropped, with the rest of that run's output (it refuses an order not placed
on the node, or one that ended more than five minutes ago). One report is sent at a time. The node holds 64 MiB of unsent output
at most, never a run's last piece past that, and what it dropped there is counted in the pieces that follow. When the
node stops, it sends what its runs wrote last, their last pieces included, within the stop's allowance. A run the node takes up after a restart is not
followed again: its output from then on is not sent. One whose output the engine stops telling before its end gets
what came and no last piece; the platform closes its logs five minutes after the run's end. The output is the job's own: it may name the card, and it goes to
the account that ordered it and nowhere else.

### What a job lands

An order whose placement says `land` also has `/land`, writable, with `/land/.tmp` inside it. A job writes a file under `.tmp` and renames it to `/land/<name>`: the rename is what says it is done, and the job holds no url, key or network for it. Both directories are under the disk's `peer/`, which the job cannot otherwise reach, so a job cannot swap them for a link, whatever else it is given.

- **Taken:** every second, and once more when the job has ended, the node moves each regular file others may read to `peer/taken/`, out of the job's reach, then opens it without following a link. At most 64 wait so at a time, and the rest stay in `/land`, where the job still sees them, until there is room. A dot name is the job's own and is never looked at. A name past 200 of `A-Z a-z 0-9 . _ -`, a link, a directory, a device, a file others cannot read, and a name already stored stay where they are, with one line in the job's logs saying why. A file the node then cannot open, because it became a link, a device or private after the look, is dropped, with one line saying so.
- **Stored:** one at a time per order, `begin-job-landing` (`Order`, `Name`, `Bytes`) answers one presigned PUT, the exact size of the file is sent to it, and `complete-job-landing` (`Order`, `Upload`, `Sha256`) ends it; the hash is of the bytes sent, and the file then leaves the disk. A url stays in the node's memory and reaches no log or fact. A PUT that fails is tried again at the same url, three times, then with a new one; a completion the platform does not answer is sent again, without sending the bytes again, and one it refuses has discarded the upload, so the file starts again from `begin-job-landing`.
- **In the account's own store:** where `begin-job-landing` answers `store` (its `url` and the `key` to write) instead of a url, the node writes the file there itself in one request it signs for an hour: a PUT on `s3`, a Put Blob on `azure-blob`, which is why a file is at most 5 GiB or 5000 MiB there. It does so only when it holds the key to that same store and the key lies under its prefix, as for an output; otherwise the file stays on the disk and the job's logs say "not stored: the node holds no key for the store its door named for it". A write that fails is tried again three times, then the door is asked again; then `complete-job-landing` ends it as above.
- **Refused:** a file the platform refuses (a name, the quota, `jobs.landed_per_order`, past 5 GiB) stays on the disk, the job's logs say why once, and it is tried again after a minute, so a quota freed lets it land.
- **The end:** the last sweep runs after the end is told, for 30 minutes at most with a file still being sent when the end came, which counts against the output's own window, before `/output` is uploaded and before the disk goes, whatever the end, so it adds nothing to the time billed. By then the job's logs have ended, so what is refused in that sweep is in the node's log alone. What a node had not stored when it restarts goes with the disk, as an order it was running ends at its next start. What is stored stands whatever the order's end.

The node's host can read what a job lands, as it can its inputs and memory, and `Sha256` is the node's word. A job that needs the file again keeps a copy.

## What it logs

A copy of what it writes at info and above leaves the machine: every 10 s, with `report-node-logs`, through the API with the node's key, for the
platform's administrators. Never a job's output, and never what is below info, whatever `RUST_LOG` says.

To stderr, filtered by `RUST_LOG`: on a host with one kind of card, one line at start saying which kind is not read
and why (`no AMD card is read: ...` or `no NVIDIA card is read: ...`); one line at start with the node's name, the commit it was built from (`unknown` when it knows none), the driver, the devices seen (name,
memory, compute), the isolation, the closed box's ceilings and the user its jobs run as, the disk floor, the image's bound, the pull's bound, the longest pull, the output's bound and the registries (`*` when any is allowed), a warning when `WINDLET_NODE_MEMBER_REGISTRIES` is `*`, since a renter's own registry can then steer the host's Docker, one for each entry named with its scheme's default port, since it never matches an image written without the port, whether it offers orders a network, a warning when `WINDLET_NODE_MEMBER_JOB_NETWORK` is on and the engine does not hold a network closed, since it then offers none, a warning when `WINDLET_NODE_MEMBER_SMALLEST_SIZE` is still set, since it is no longer read, a warning when `WINDLET_NODE_MEMBER_JOB_MEMORY` is under the smallest size's floor, since every order is then refused, one with the busy
rule's thresholds, and one with the room on the engine's disk, a warning when it is under the floor, since an order is then refused unless letting go of what pulls given up left brings it over, or not known, since every order is then refused; how many
runs an earlier run left, when it left any, and how many records it left half-written (removed), could not read
(moved to `runs/broken/`, logged once) or belong to another node or account (left alone); that `runs/` itself could
not be read, or was not read within the call's bound, when so (its records are then not handled at that start, and
the start goes on); that the records which do not read or were left half-written were not set aside within a second
call's bound, which the start also waits for before the stream opens, when so (they are left as they are, and the
start goes on); a run that could not be recorded (it goes on);
a container an earlier run started but did not record, found by its order's name, or an engine that could not say
whether there is one (asked again, logged once); a container that could not be stopped (its record kept); then what happens: the onboarding claimed, claimed again or refused; the stream
open or lost, readings refused, an order placed, its pull, start, end or stop, its image removed or left on the
engine, a runtime pulled, kept, removed or not, facts refused or sent again; an order's output that cannot be followed (not sent), that could not be
followed to its end, that passed the node's bounds (with the bytes dropped), or that the platform refused (dropped);
that the platform has not taken the output for a while and the node drops what comes past 64 MiB (once until it takes
some again); that another build is the latest released, with how to upgrade it (once for each build; never the
address of `WINDLET_NODE_MEMBER_RELEASES`, which may be a place of the host's own), or that
the check is off or cannot run with no build known; that it drains for another build, asks its installer for it, stops
draining (the platform wants its build again, its installer refused, with the reason, or it was not restarted within
its bound), that a wanted build failed on its host before, that its host set up no upgrades, or that it came up
on the build it asked for; at start, the values the platform set that are in force, or that `settings.json` cannot be used; a value the platform set that it refuses, with why (once for each value); that it restarts to run on changed settings, naming them, or that they could not be written; and that the jobs' last output was not all read and sent before the node stopped. Never the
key, the onboarding token, the account or the platform's address, and never a device's id. What a client wrote, an order's image or a stop's
reason, is logged quoted with its control characters escaped, so it cannot forge a line.

## How it is built and shipped

As the rest of this workspace: `scripts/gate.sh all` (or `pwsh scripts/gate.ps1 all`) runs its format check, clippy,
tests and release build, the member's tests on Linux, and `windlet-node member` ships inside the `windlet-node` binary of
each release. `WINDLET_NODE_MEMBER_BUILD`, set to the full sha at build time, is the build the node reports; without it
the build is the checkout's `HEAD`.
