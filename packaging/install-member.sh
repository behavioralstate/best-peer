#!/bin/sh
set -eu

main() {
releases="${WINDLET_NODE_MEMBER_RELEASES:-https://github.com/windlet-io/Windlet.Node/releases/latest/download}"
releases="${releases%/}"
proto='=https'
case "$releases" in http://127.0.0.1:* | http://localhost:* | http://\[::1\]:*) proto='=http,https' ;; esac
archive=windlet-node-x86_64-unknown-linux-gnu.tar.gz
inside=windlet-node-x86_64-unknown-linux-gnu
bin=/usr/local/bin/windlet-node
unit=/etc/systemd/system/windlet-node-member.service
helper_bin=/usr/local/bin/windlet-node-disk
guard_bin=/usr/local/bin/windlet-node-docker-guard
units=/etc/systemd/system
lib=/usr/local/lib/windlet-node-member
data=/var/lib/windlet-node-member
conf=/etc/windlet-node-member
env_file="$conf/env"

fail() {
	echo "windlet-node member install: $*" >&2
	exit 1
}

usage() {
	cat <<'USAGE'
Installs or upgrades windlet-node, and runs `windlet-node member` as the systemd service windlet-node-member, with
windlet-node's disk helper and the root side of the member's upgrades.

  curl -fsSL https://github.com/windlet-io/Windlet.Node/releases/latest/download/install-member.sh | sudo sh
  ... | sudo sh -s -- --version <x.y.z>

--version <x.y.z>  installs that release of windlet-node's, not the latest
--build <sha>      installs only when that build is the release's, and refuses otherwise
--tune-docker      also sets Docker's max-concurrent-downloads to 8, for faster pulls; Docker's settings are left alone
                   without it
--no-firewall      installs no firewall for the node (windlet-node-member-firewall), for a host whose own firewall
                   holds the node's user and its doors as the member's README says; kept for later runs and
                   upgrades until /etc/windlet-node-member/no-firewall is removed

Every release's SHA256SUMS is signed by windlet-node's release key, which this installer holds and keeps in
/etc/windlet-node-member/release-key.pem: nothing is installed from a release whose signature does not match it, and
the node's own upgrades check every later release against the key kept there.

WINDLET_NODE_MEMBER_RELEASES names another place the releases are read from (https, or http on this machine's loopback):
its latest, SHA256SUMS, install-member.sh and the Linux archive.
USAGE
}

build=""
version=""
tune_docker=no
firewall=yes
[ ! -e /etc/windlet-node-member/no-firewall ] || firewall=no
while [ $# -gt 0 ]; do
	case "$1" in
	--no-firewall)
		firewall=no
		shift
		;;
	--tune-docker)
		tune_docker=yes
		shift
		;;
	--version)
		[ $# -ge 2 ] || fail "--version takes a release's version, as 0.0.45"
		version="$2"
		shift 2
		;;
	--version=*)
		version="${1#--version=}"
		shift
		;;
	--build)
		[ $# -ge 2 ] || fail "--build takes a build's sha"
		build="$2"
		shift 2
		;;
	--build=*)
		build="${1#--build=}"
		shift
		;;
	-h | --help)
		usage
		exit 0
		;;
	*) fail "unknown argument '$1' (--help says what it takes)" ;;
	esac
done

[ "$(id -u)" = 0 ] || fail "run it as root (sudo sh)"
[ "$(uname -s)" = Linux ] && [ "$(uname -m)" = x86_64 ] || fail "windlet-node member is released for Linux on x86_64 only"
for tool in curl tar sha256sum openssl cmp awk systemctl useradd usermod install getent runuser; do
	command -v "$tool" >/dev/null 2>&1 || fail "$tool is needed and is not installed"
done
getent group docker >/dev/null || fail "Docker is not installed: install Docker Engine first, then run this again"
[ "$firewall" = no ] || command -v nft >/dev/null 2>&1 ||
	fail "nft is needed for the node's firewall and is not installed (nftables): install it, or run with --no-firewall when the host's own firewall holds the node"

is_sha() {
	printf '%s' "$1" | grep -Eq '^[0-9a-f]{40}$'
}
[ -z "$build" ] || is_sha "$build" || fail "a build is named by its 40-character sha"
from="$releases"
if [ -n "$version" ]; then
	printf '%s' "$version" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$' || fail "--version takes a release's version, as 0.0.45, not '$version'"
	[ -z "${WINDLET_NODE_MEMBER_RELEASES:-}" ] || fail "--version installs one of windlet-node's own releases, and WINDLET_NODE_MEMBER_RELEASES names another place: unset it"
	from="https://github.com/windlet-io/Windlet.Node/releases/download/v$version"
fi

version_at_least() {
	[ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -n 1)" = "$2" ]
}
libc="$(getconf GNU_LIBC_VERSION 2>/dev/null | sed -n 's/^glibc //p')"
[ -n "$libc" ] || fail "this host's glibc is not known: windlet-node needs glibc 2.35 or later (Ubuntu 22.04, Debian 12 and on): nothing was installed"
version_at_least "$libc" 2.35 ||
	fail "this host has glibc $libc, and windlet-node needs 2.35 or later (Ubuntu 22.04, Debian 12 and on): nothing was installed"
kernel="$(uname -r | sed -n 's/^\([0-9][0-9]*\.[0-9][0-9]*\).*/\1/p')"
[ -n "$kernel" ] && version_at_least "$kernel" 5.8 ||
	fail "this host runs Linux ${kernel:-$(uname -r)}, and windlet-node's disk helper needs 5.8 or later (it configures loop devices with LOOP_CONFIGURE): nothing was installed"
command -v mkfs.ext4 >/dev/null 2>&1 || fail "mkfs.ext4 is needed by windlet-node's disk helper and is not installed (e2fsprogs): nothing was installed"
[ -c /dev/loop-control ] || modprobe loop >/dev/null 2>&1 || true
[ -c /dev/loop-control ] || fail "/dev/loop-control is not there, and the disk helper needs loop devices: load the loop module (modprobe loop) or use a kernel that has it: nothing was installed"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

fetch() {
	curl -fsSL --proto "$proto" --proto-redir "$proto" --max-redirs 3 --retry 3 -o "$2" "$from/$1" || fail "could not download $from/$1: nothing was installed"
}

cat >"$tmp/release-key.pem" <<'KEY'
-----BEGIN PUBLIC KEY-----
MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEFd9H+W7IxrZ5U/0W7RtLnvAjvr0+
we9WV5oSvtOXltOmYLZ0PU0FrFcgJQ3W3qcmnDs0b8TNqwwHHlMVIm4oIA==
-----END PUBLIC KEY-----
KEY

checked() {
	sum="$(awk -v f="$1" '$2 == f || $2 == "*" f { print $1; exit }' "$tmp/SHA256SUMS")"
	[ -n "$sum" ] || fail "the release's SHA256SUMS names no $1: nothing was installed"
	echo "$sum  $tmp/$1" | sha256sum -c --quiet - >/dev/null 2>&1 ||
		fail "$1 does not match the release's SHA256SUMS (a release may have landed while this ran: run it again): nothing was installed"
}

fetch SHA256SUMS "$tmp/SHA256SUMS"
fetch SHA256SUMS.sig "$tmp/SHA256SUMS.sig"
openssl dgst -sha256 -verify "$tmp/release-key.pem" -signature "$tmp/SHA256SUMS.sig" "$tmp/SHA256SUMS" >/dev/null 2>&1 ||
	fail "the release's SHA256SUMS is not signed by windlet-node's release key: nothing was installed"
fetch latest "$tmp/latest"
checked latest
latest="$(tr -d ' \r\n' <"$tmp/latest")"
is_sha "$latest" || fail "the release names no build by its sha: nothing was installed"
[ -z "$build" ] || [ "$build" = "$latest" ] || fail "build $build is not the release's build ($latest): nothing was installed"
build="$latest"

echo "Installing windlet-node build $build from $from."
fetch "$archive" "$tmp/$archive"
checked "$archive"
tar -xzf "$tmp/$archive" -C "$tmp" || fail "$archive could not be unpacked: nothing was installed"
for file in windlet-node windlet-node-disk windlet-node-disk.socket windlet-node-disk@.service windlet-node-member.service \
	windlet-node-docker-guard windlet-node-docker-guard.socket windlet-node-docker-guard.service; do
	[ -f "$tmp/$inside/$file" ] || fail "$archive holds no $file: nothing was installed"
done
grep -q "$build" "$tmp/$inside/windlet-node" || fail "the binary in $archive is not build $build: nothing was installed"
fetch install-member.sh "$tmp/install-member.sh"
checked install-member.sh

getent passwd windlet-node >/dev/null || useradd --system --home-dir "$data" --shell /usr/sbin/nologin --user-group windlet-node
usermod --groups '' windlet-node
getent passwd windlet-node-guard >/dev/null ||
	useradd --system --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin --user-group windlet-node-guard
usermod --groups docker,windlet-node windlet-node-guard

install -d -m 0700 -o root -g root "$conf"
install -m 0644 -o root -g root "$tmp/release-key.pem" "$conf/release-key.pem"
if [ ! -e "$env_file" ]; then
	install -m 0600 -o root -g root /dev/null "$env_file"
	cat >"$env_file" <<ENV
WINDLET_NODE_MEMBER_DOOR=
WINDLET_NODE_MEMBER_ACCOUNT=
WINDLET_NODE_MEMBER_NODE=
WINDLET_NODE_MEMBER_NODE_KEY=
WINDLET_NODE_MEMBER_DATA=$data
WINDLET_NODE_MEMBER_RELEASES=$releases
ENV
fi

given_data="$(sed -n 's/^WINDLET_NODE_MEMBER_DATA=//p' "$env_file" | tail -n 1)"
[ -z "$given_data" ] || [ "$given_data" = "$data" ] ||
	echo "$env_file names WINDLET_NODE_MEMBER_DATA=$given_data: the node upgrades itself only with $data, where its upgrades answer it; it stays on its build otherwise."

was_running=no
systemctl is-active --quiet windlet-node-member 2>/dev/null && was_running=yes
at_boot=yes
[ -e "$unit" ] && ! systemctl is-enabled --quiet windlet-node-member 2>/dev/null && at_boot=no

if [ -e "$bin" ] && ! cmp -s "$bin" "$tmp/$inside/windlet-node"; then
	cp -p "$bin" "$bin.previous"
fi
install -m 0755 -o root -g root "$tmp/$inside/windlet-node" "$bin.new"
mv -f "$bin.new" "$bin"
install -m 0644 -o root -g root "$tmp/$inside/windlet-node-member.service" "$unit"
install -m 0755 -o root -g root "$tmp/$inside/windlet-node-disk" "$helper_bin.new"
mv -f "$helper_bin.new" "$helper_bin"
install -m 0644 -o root -g root "$tmp/$inside/windlet-node-disk.socket" "$tmp/$inside/windlet-node-disk@.service" "$units/"
install -m 0755 -o root -g root "$tmp/$inside/windlet-node-docker-guard" "$guard_bin.new"
mv -f "$guard_bin.new" "$guard_bin"
install -m 0644 -o root -g root "$tmp/$inside/windlet-node-docker-guard.socket" "$tmp/$inside/windlet-node-docker-guard.service" "$units/"

install -d -m 0755 -o root -g root "$lib"
install -d -m 0700 -o windlet-node -g windlet-node "$data"
runuser -u windlet-node -- mkdir -p -m 0700 "$data/upgrade"
printf '%s\n' "$releases" >"$tmp/releases"
install -m 0644 -o root -g root "$tmp/releases" "$conf/releases"
printf '%s\n' "$build" >"$tmp/build"
install -m 0644 -o root -g root "$tmp/build" "$conf/build"
cat >"$tmp/upgrade" <<'UPGRADE'
#!/bin/sh
set -eu

dir=/var/lib/windlet-node-member/upgrade
conf=/etc/windlet-node-member
lib=/usr/local/lib/windlet-node-member
bin=/usr/local/bin/windlet-node
unit=/etc/systemd/system/windlet-node-member.service
helper_bin=/usr/local/bin/windlet-node-disk
guard_bin=/usr/local/bin/windlet-node-docker-guard
units=/etc/systemd/system
bound="${WINDLET_NODE_MEMBER_UPGRADE_BOUND:-600}"

say() {
	echo "windlet-node member upgrade: $*"
}

is_sha() {
	printf '%s' "$1" | grep -Eq '^[0-9a-f]{40}$'
}

as_node() {
	runuser -u windlet-node -- "$@"
}

small() {
	as_node timeout 5 head -c 65536 "$1" 2>/dev/null || true
}

answer() {
	printf '%s\n' "$2" | as_node sh -c 'umask 022 && rm -f ".$1.partial" && set -C && cat >".$1.partial" && mv -fT ".$1.partial" "$1"' sh "$1" ||
		say "$1 could not be written in $dir"
}

forget() {
	as_node rm -f "$@"
}

cd "$dir" 2>/dev/null || exit 0
[ "$(pwd -P)" = "$dir" ] || {
	say "$dir is not a directory of its own: nothing is upgraded"
	exit 1
}
wanted="$(small wanted | tr -d ' \r\n')"
forget wanted
[ -n "$wanted" ] || exit 0
is_sha "$wanted" || {
	say "the node asked for something that is not a build's sha: nothing is upgraded"
	exit 0
}

refuse() {
	say "build $wanted is not installed: $1"
	answer refused "$wanted $1"
	exit 0
}

case "$bound" in
'' | 0* | *[!0-9]*) refuse "the host's WINDLET_NODE_MEMBER_UPGRADE_BOUND is not a number of seconds from 60 to 1200: set it so on windlet-node-member-upgrade.service" ;;
esac
[ "$bound" -ge 60 ] && [ "$bound" -le 1200 ] ||
	refuse "the host's WINDLET_NODE_MEMBER_UPGRADE_BOUND is not a number of seconds from 60 to 1200: set it so on windlet-node-member-upgrade.service"

failed="$(small failed | grep -E '^[0-9a-f]{40}$' || true)"
printf '%s\n' "$failed" | grep -qx "$wanted" && refuse "it did not come up on this host before"

releases="$(head -n 1 "$conf/releases")"
proto='=https'
case "$releases" in http://127.0.0.1:* | http://localhost:* | http://\[::1\]:*) proto='=http,https' ;; esac
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
fetch() {
	curl -fsSL --proto "$proto" --proto-redir "$proto" --max-redirs 3 --retry 3 -o "$2" "$releases/$1"
}
checked() {
	sum="$(awk -v f="$1" '$2 == f || $2 == "*" f { print $1; exit }' "$tmp/SHA256SUMS")"
	[ -n "$sum" ] && echo "$sum  $tmp/$1" | sha256sum -c --quiet - >/dev/null 2>&1
}

fetch SHA256SUMS "$tmp/SHA256SUMS" || refuse "the releases could not be reached"
fetch SHA256SUMS.sig "$tmp/SHA256SUMS.sig" || refuse "the release's signature could not be downloaded"
[ -f "$conf/release-key.pem" ] || refuse "this host keeps no release key in $conf: install the node again with install-member.sh"
openssl dgst -sha256 -verify "$conf/release-key.pem" -signature "$tmp/SHA256SUMS.sig" "$tmp/SHA256SUMS" >/dev/null 2>&1 ||
	refuse "the release's SHA256SUMS is not signed by the release key this host keeps"
fetch latest "$tmp/latest" || refuse "the releases could not be reached"
checked latest || refuse "the latest release's checksums do not match"
[ "$(tr -d ' \r\n' <"$tmp/latest")" = "$wanted" ] || refuse "it is not the latest released"
fetch install-member.sh "$tmp/install-member.sh" || refuse "its installer could not be downloaded"
checked install-member.sh || refuse "its installer does not match the release's SHA256SUMS"

put_back() {
	say "build $wanted is put back: $1"
	install -m 0755 -o root -g root "$lib/before/windlet-node" "$bin.new"
	mv -f "$bin.new" "$bin"
	install -m 0644 -o root -g root "$lib/before/windlet-node-member.service" "$unit"
	install -m 0755 -o root -g root "$lib/before/windlet-node-disk" "$helper_bin.new"
	mv -f "$helper_bin.new" "$helper_bin"
	install -m 0644 -o root -g root "$lib/before/windlet-node-disk.socket" "$lib/before/windlet-node-disk@.service" "$units/"
	if [ -e "$lib/before/windlet-node-docker-guard" ]; then
		install -m 0755 -o root -g root "$lib/before/windlet-node-docker-guard" "$guard_bin.new"
		mv -f "$guard_bin.new" "$guard_bin"
		install -m 0644 -o root -g root "$lib/before/windlet-node-docker-guard.socket" "$lib/before/windlet-node-docker-guard.service" "$units/"
	else
		usermod --groups docker windlet-node
	fi
	[ -e "$lib/before/build" ] && install -m 0644 -o root -g root "$lib/before/build" "$conf/build"
	systemctl daemon-reload
	systemctl restart windlet-node-disk.socket || true
	systemctl try-restart windlet-node-docker-guard.service || true
	systemctl restart windlet-node-member || true
	answer failed "$(printf '%s\n%s' "$failed" "$wanted" | grep -E '^[0-9a-f]{40}$')"
	forget pending accepted
	exit 1
}

rm -rf "$lib/before"
install -d -m 0700 -o root -g root "$lib/before"
cp -p "$bin" "$lib/before/windlet-node"
cp -p "$unit" "$lib/before/windlet-node-member.service"
cp -p "$helper_bin" "$lib/before/windlet-node-disk"
cp -p "$units/windlet-node-disk.socket" "$units/windlet-node-disk@.service" "$lib/before/"
if [ -e "$guard_bin" ]; then
	cp -p "$guard_bin" "$lib/before/windlet-node-docker-guard"
	cp -p "$units/windlet-node-docker-guard.socket" "$units/windlet-node-docker-guard.service" "$lib/before/"
fi
[ -e "$conf/build" ] && cp -p "$conf/build" "$lib/before/build"
forget accepted
answer pending "$wanted"
say "installing build $wanted, which the node asked for"
if ! WINDLET_NODE_MEMBER_RELEASES="$releases" sh "$tmp/install-member.sh" --build "$wanted"; then
	if cmp -s "$bin" "$lib/before/windlet-node"; then
		forget pending
		refuse "its installer stopped before it changed the node"
	fi
	put_back "its installer failed"
fi
until=$(($(date +%s) + bound))
while [ "$(date +%s)" -lt "$until" ]; do
	if [ "$(small accepted | tr -d ' \r\n')" = "$wanted" ]; then
		forget accepted pending
		rm -rf "$lib/before"
		say "build $wanted came up and the door accepts its readings: the upgrade is kept"
		exit 0
	fi
	sleep 5
done
put_back "it did not come up with its readings accepted within ${bound}s"
UPGRADE
install -m 0755 -o root -g root "$tmp/upgrade" "$lib/upgrade.new"
mv -f "$lib/upgrade.new" "$lib/upgrade"
cat >"$tmp/windlet-node-member-upgrade.service" <<'SERVICE'
[Unit]
Description=windlet-node member upgrade, asked for by the node
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
ExecStart=/usr/local/lib/windlet-node-member/upgrade
TimeoutStartSec=30min
SERVICE
cat >"$tmp/windlet-node-member-upgrade.path" <<'PATH'
[Unit]
Description=windlet-node member upgrade requests

[Path]
PathExists=/var/lib/windlet-node-member/upgrade/wanted
Unit=windlet-node-member-upgrade.service

[Install]
WantedBy=multi-user.target
PATH
install -m 0644 -o root -g root "$tmp/windlet-node-member-upgrade.service" "$tmp/windlet-node-member-upgrade.path" "$units/"

cat >"$tmp/firewall" <<'FIREWALL'
#!/bin/sh
# The node's firewall, loaded before windlet-node-member starts: the node's user reaches no private, loopback or
# link-local address but DNS, its jobs' relay address and its own door's; only it and root reach the relay address and
# the doors' bridge; and a job's door reaches no private address and nothing on the host, nor is reached by anything
# but its relay.
set -eu
uid="$(id -u windlet-node)"
door="$(sed -n 's/^WINDLET_NODE_MEMBER_DOOR=//p' /etc/windlet-node-member/env 2>/dev/null | tail -n 1)"
host="${door#*://}"
host="${host%%/*}"
host="${host##*@}"
case "$host" in
\[*)
	host="${host#\[}"
	host="${host%%]*}"
	;;
*) host="${host%:*}" ;;
esac
door4=""
door6=""
case "$host" in
'') ;;
*:*) door6="$host" ;;
*[!0-9.]*)
	for address in $(getent ahosts "$host" 2>/dev/null | awk '{ print $1 }' | sort -u); do
		case "$address" in
		*:*) door6="$door6${door6:+, }$address" ;;
		*) door4="$door4${door4:+, }$address" ;;
		esac
	done
	;;
*) door4="$host" ;;
esac
{
	echo "table inet windlet_node_member"
	echo "delete table inet windlet_node_member"
	cat <<RULES
table inet windlet_node_member {
	set private4 {
		type ipv4_addr; flags interval
		elements = { 0.0.0.0/8, 10.0.0.0/8, 100.64.0.0/10, 127.0.0.0/8, 169.254.0.0/16, 172.16.0.0/12, 192.0.0.0/24, 192.168.0.0/16, 198.18.0.0/15, 224.0.0.0/3 }
	}
	set private6 {
		type ipv6_addr; flags interval
		elements = { ::/128, ::1/128, ::ffff:0:0/96, fc00::/7, fe80::/10, ff00::/8 }
	}
	chain output {
		type filter hook output priority filter; policy accept;
		ip daddr 127.77.0.1 meta skuid != { 0, $uid } reject
		oifname "bp-doors" meta skuid != { 0, $uid } ct state new reject
		meta skuid $uid jump node
	}
	chain node {
		udp dport 53 accept
		tcp dport 53 accept
		ip daddr 127.77.0.1 accept
RULES
	[ -z "$door4" ] || echo "		ip daddr { $door4 } accept"
	[ -z "$door6" ] || echo "		ip6 daddr { $door6 } accept"
	cat <<'RULES'
		ip daddr @private4 reject
		ip6 daddr @private6 reject
	}
	chain forward {
		type filter hook forward priority filter; policy accept;
		oifname "bp-doors" ct state new drop
		iifname "bp-doors" udp dport 53 accept
		iifname "bp-doors" tcp dport 53 accept
		iifname "bp-doors" ip daddr @private4 reject
		iifname "bp-doors" ip6 daddr @private6 reject
	}
	chain input {
		type filter hook input priority filter; policy accept;
		iifname "bp-doors" ct state established,related accept
		iifname "bp-doors" drop
	}
}
RULES
} | nft -f -
FIREWALL
cat >"$tmp/windlet-node-member-firewall.service" <<'SERVICE'
[Unit]
Description=windlet-node member firewall: what the node's user and its jobs' doors may reach
Before=windlet-node-member.service
PartOf=windlet-node-member.service

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/local/lib/windlet-node-member/firewall
ExecStop=/usr/sbin/nft delete table inet windlet_node_member
SERVICE
cat >"$tmp/firewall.conf" <<'DROPIN'
[Unit]
Requires=windlet-node-member-firewall.service
After=windlet-node-member-firewall.service
DROPIN
if [ "$firewall" = yes ]; then
	install -m 0755 -o root -g root "$tmp/firewall" "$lib/firewall"
	sed -i "s#^ExecStop=/usr/sbin/nft#ExecStop=$(command -v nft)#" "$tmp/windlet-node-member-firewall.service"
	install -m 0644 -o root -g root "$tmp/windlet-node-member-firewall.service" "$units/"
	install -d -m 0755 -o root -g root "$units/windlet-node-member.service.d"
	install -m 0644 -o root -g root "$tmp/firewall.conf" "$units/windlet-node-member.service.d/firewall.conf"
	rm -f "$conf/no-firewall"
else
	: >"$conf/no-firewall"
	systemctl stop windlet-node-member-firewall >/dev/null 2>&1 || true
	rm -f "$units/windlet-node-member.service.d/firewall.conf" "$units/windlet-node-member-firewall.service" "$lib/firewall"
	echo "No firewall is installed for the node (--no-firewall): the host's own firewall holds the node's user and its doors, as the member's README says."
fi

systemctl daemon-reload
if [ "$firewall" = yes ]; then
	systemctl restart windlet-node-member-firewall ||
		fail "the node's firewall did not load, so the node is not started: journalctl -u windlet-node-member-firewall says why"
fi
if [ "$at_boot" = yes ]; then
	systemctl enable windlet-node-member >/dev/null 2>&1
else
	echo "windlet-node-member is left as its owner set it: not started at boot (systemctl enable windlet-node-member starts it at boot)."
fi
systemctl enable windlet-node-member-upgrade.path >/dev/null 2>&1
systemctl start windlet-node-member-upgrade.path
systemctl enable windlet-node-disk.socket >/dev/null 2>&1
systemctl restart windlet-node-disk.socket
systemctl enable windlet-node-docker-guard.socket >/dev/null 2>&1
systemctl restart windlet-node-docker-guard.socket
systemctl try-restart windlet-node-docker-guard.service

docker_conf=/etc/docker/daemon.json
downloads=8
if [ "$tune_docker" = no ]; then
	echo "Docker's settings are left as they are (--tune-docker sets max-concurrent-downloads to $downloads, for faster pulls)."
elif ! command -v dockerd >/dev/null 2>&1; then
	echo "Docker's settings are left as they are: dockerd is not on root's PATH, so $docker_conf may not be the file this Docker reads."
elif grep -q '"max-concurrent-downloads"' "$docker_conf" 2>/dev/null || systemctl cat docker 2>/dev/null | grep -Eq -- '--(max-concurrent-downloads|config-file)'; then
	echo "Docker's max-concurrent-downloads is left as Docker's own settings have it."
else
	case "$(cat "$docker_conf" 2>/dev/null | tr -d ' \t\r\n')" in
	'' | '{}') printf '{\n    "max-concurrent-downloads": %s\n}\n' "$downloads" >"$tmp/daemon.json" ;;
	*) awk -v n="$downloads" '!done && sub(/\{/, "{\n    \"max-concurrent-downloads\": " n ",") { done = 1 } { print }' "$docker_conf" >"$tmp/daemon.json" ;;
	esac
	if dockerd --validate --config-file "$tmp/daemon.json" >/dev/null 2>&1; then
		[ -e "$docker_conf" ] && cp -p "$docker_conf" "$docker_conf.before-windlet-node"
		install -d -m 0755 /etc/docker
		cat "$tmp/daemon.json" >"$docker_conf"
		if systemctl reload docker 2>/dev/null; then
			echo "Docker now downloads up to $downloads layers at once (max-concurrent-downloads in $docker_conf)."
		else
			echo "max-concurrent-downloads is $downloads in $docker_conf, and systemctl reload docker failed: Docker takes it when it next starts."
		fi
	else
		echo "Docker's settings are left as they are: dockerd --validate refused $docker_conf with max-concurrent-downloads added (a Docker older than 23 has no --validate)."
	fi
fi

set_in_env() {
	grep -Eq "^$1=.+" "$env_file"
}

short="$(printf '%s' "$build" | cut -c1-7)"
if set_in_env WINDLET_NODE_MEMBER_DOOR && set_in_env WINDLET_NODE_MEMBER_ACCOUNT && set_in_env WINDLET_NODE_MEMBER_NODE &&
	{ set_in_env WINDLET_NODE_MEMBER_NODE_KEY || set_in_env WINDLET_NODE_MEMBER_ONBOARDING_TOKEN; }; then
	[ "$was_running" = yes ] && echo "Restarting windlet-node-member: the orders it was running end as stopped."
	systemctl restart windlet-node-member
	[ -e "$bin.previous" ] && echo "The build it replaced is kept as $bin.previous."
	sleep 5
	if ! systemctl is-active --quiet windlet-node-member; then
		echo "windlet-node member build $short is installed and did not stay up: journalctl -u windlet-node-member -n 20 says why." >&2
		exit 1
	fi
	echo "windlet-node member build $short is installed and running. Its log: journalctl -u windlet-node-member -f"
	echo "It upgrades itself, while it runs no order, when its door says its account upgrades nodes automatically; what its installer did then: journalctl -u windlet-node-member-upgrade"
else
	echo "windlet-node member build $short is installed, and not started: $env_file needs the door, the node's account, its name and its key."
	echo "Edit it as root (WINDLET_NODE_MEMBER_DOOR, WINDLET_NODE_MEMBER_ACCOUNT, WINDLET_NODE_MEMBER_NODE, WINDLET_NODE_MEMBER_NODE_KEY as the door showed them), then: systemctl restart windlet-node-member"
fi
exit 0
}

main "$@"
