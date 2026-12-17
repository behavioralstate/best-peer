#!/bin/sh
set -eu

main() {
releases="${BEST_PEER_MEMBER_RELEASES:-https://github.com/behavioralstate/best-peer/releases/latest/download}"
releases="${releases%/}"
proto='=https'
case "$releases" in http://127.0.0.1:* | http://localhost:* | http://\[::1\]:*) proto='=http,https' ;; esac
archive=best-peer-x86_64-unknown-linux-gnu.tar.gz
inside=best-peer-x86_64-unknown-linux-gnu
bin=/usr/local/bin/best-peer
unit=/etc/systemd/system/best-peer-member.service
helper_bin=/usr/local/bin/best-peer-disk
units=/etc/systemd/system
lib=/usr/local/lib/best-peer-member
data=/var/lib/best-peer-member
conf=/etc/best-peer-member
env_file="$conf/env"

fail() {
	echo "best-peer member install: $*" >&2
	exit 1
}

usage() {
	cat <<'USAGE'
Installs or upgrades best-peer, and runs `best-peer member` as the systemd service best-peer-member, with
best-peer's disk helper and the root side of the member's upgrades.

  curl -fsSL https://github.com/behavioralstate/best-peer/releases/latest/download/install-member.sh | sudo sh
  ... | sudo sh -s -- --version <x.y.z>

--version <x.y.z>  installs that release of best-peer's, not the latest
--build <sha>      installs only when that build is the release's, and refuses otherwise

Every release's SHA256SUMS is signed by best-peer's release key, which this installer holds and keeps in
/etc/best-peer-member/release-key.pem: nothing is installed from a release whose signature does not match it, and
the node's own upgrades check every later release against the key kept there.

BEST_PEER_MEMBER_RELEASES names another place the releases are read from (https, or http on this machine's loopback):
its latest, SHA256SUMS, install-member.sh and the Linux archive.
USAGE
}

build=""
version=""
while [ $# -gt 0 ]; do
	case "$1" in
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
[ "$(uname -s)" = Linux ] && [ "$(uname -m)" = x86_64 ] || fail "best-peer member is released for Linux on x86_64 only"
for tool in curl tar sha256sum openssl cmp awk systemctl useradd usermod install getent runuser; do
	command -v "$tool" >/dev/null 2>&1 || fail "$tool is needed and is not installed"
done
getent group docker >/dev/null || fail "Docker is not installed: install Docker Engine first, then run this again"

is_sha() {
	printf '%s' "$1" | grep -Eq '^[0-9a-f]{40}$'
}
[ -z "$build" ] || is_sha "$build" || fail "a build is named by its 40-character sha"
from="$releases"
if [ -n "$version" ]; then
	printf '%s' "$version" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$' || fail "--version takes a release's version, as 0.0.45, not '$version'"
	[ -z "${BEST_PEER_MEMBER_RELEASES:-}" ] || fail "--version installs one of best-peer's own releases, and BEST_PEER_MEMBER_RELEASES names another place: unset it"
	from="https://github.com/behavioralstate/best-peer/releases/download/v$version"
fi

version_at_least() {
	[ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -n 1)" = "$2" ]
}
libc="$(getconf GNU_LIBC_VERSION 2>/dev/null | sed -n 's/^glibc //p')"
[ -n "$libc" ] || fail "this host's glibc is not known: best-peer needs glibc 2.35 or later (Ubuntu 22.04, Debian 12 and on): nothing was installed"
version_at_least "$libc" 2.35 ||
	fail "this host has glibc $libc, and best-peer needs 2.35 or later (Ubuntu 22.04, Debian 12 and on): nothing was installed"
kernel="$(uname -r | sed -n 's/^\([0-9][0-9]*\.[0-9][0-9]*\).*/\1/p')"
[ -n "$kernel" ] && version_at_least "$kernel" 5.8 ||
	fail "this host runs Linux ${kernel:-$(uname -r)}, and best-peer's disk helper needs 5.8 or later (it configures loop devices with LOOP_CONFIGURE): nothing was installed"
command -v mkfs.ext4 >/dev/null 2>&1 || fail "mkfs.ext4 is needed by best-peer's disk helper and is not installed (e2fsprogs): nothing was installed"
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
	fail "the release's SHA256SUMS is not signed by best-peer's release key: nothing was installed"
fetch latest "$tmp/latest"
checked latest
latest="$(tr -d ' \r\n' <"$tmp/latest")"
is_sha "$latest" || fail "the release names no build by its sha: nothing was installed"
[ -z "$build" ] || [ "$build" = "$latest" ] || fail "build $build is not the release's build ($latest): nothing was installed"
build="$latest"

echo "Installing best-peer build $build from $from."
fetch "$archive" "$tmp/$archive"
checked "$archive"
tar -xzf "$tmp/$archive" -C "$tmp" || fail "$archive could not be unpacked: nothing was installed"
for file in best-peer best-peer-disk best-peer-disk.socket best-peer-disk@.service best-peer-member.service; do
	[ -f "$tmp/$inside/$file" ] || fail "$archive holds no $file: nothing was installed"
done
grep -q "$build" "$tmp/$inside/best-peer" || fail "the binary in $archive is not build $build: nothing was installed"
fetch install-member.sh "$tmp/install-member.sh"
checked install-member.sh

getent passwd best-peer >/dev/null || useradd --system --home-dir "$data" --shell /usr/sbin/nologin --user-group best-peer
usermod --groups docker best-peer

install -d -m 0700 -o root -g root "$conf"
install -m 0644 -o root -g root "$tmp/release-key.pem" "$conf/release-key.pem"
if [ ! -e "$env_file" ]; then
	install -m 0600 -o root -g root /dev/null "$env_file"
	cat >"$env_file" <<ENV
BEST_PEER_MEMBER_DOOR=
BEST_PEER_MEMBER_ACCOUNT=
BEST_PEER_MEMBER_NODE=
BEST_PEER_MEMBER_NODE_KEY=
BEST_PEER_MEMBER_DATA=$data
BEST_PEER_MEMBER_RELEASES=$releases
ENV
fi

given_data="$(sed -n 's/^BEST_PEER_MEMBER_DATA=//p' "$env_file" | tail -n 1)"
[ -z "$given_data" ] || [ "$given_data" = "$data" ] ||
	echo "$env_file names BEST_PEER_MEMBER_DATA=$given_data: the node upgrades itself only with $data, where its upgrades answer it; it stays on its build otherwise."

was_running=no
systemctl is-active --quiet best-peer-member 2>/dev/null && was_running=yes

if [ -e "$bin" ] && ! cmp -s "$bin" "$tmp/$inside/best-peer"; then
	cp -p "$bin" "$bin.previous"
fi
install -m 0755 -o root -g root "$tmp/$inside/best-peer" "$bin.new"
mv -f "$bin.new" "$bin"
install -m 0644 -o root -g root "$tmp/$inside/best-peer-member.service" "$unit"
install -m 0755 -o root -g root "$tmp/$inside/best-peer-disk" "$helper_bin.new"
mv -f "$helper_bin.new" "$helper_bin"
install -m 0644 -o root -g root "$tmp/$inside/best-peer-disk.socket" "$tmp/$inside/best-peer-disk@.service" "$units/"

install -d -m 0755 -o root -g root "$lib"
install -d -m 0700 -o best-peer -g best-peer "$data"
runuser -u best-peer -- mkdir -p -m 0700 "$data/upgrade"
printf '%s\n' "$releases" >"$tmp/releases"
install -m 0644 -o root -g root "$tmp/releases" "$conf/releases"
printf '%s\n' "$build" >"$tmp/build"
install -m 0644 -o root -g root "$tmp/build" "$conf/build"
cat >"$tmp/upgrade" <<'UPGRADE'
#!/bin/sh
set -eu

dir=/var/lib/best-peer-member/upgrade
conf=/etc/best-peer-member
lib=/usr/local/lib/best-peer-member
bin=/usr/local/bin/best-peer
unit=/etc/systemd/system/best-peer-member.service
helper_bin=/usr/local/bin/best-peer-disk
units=/etc/systemd/system
bound="${BEST_PEER_MEMBER_UPGRADE_BOUND:-600}"

say() {
	echo "best-peer member upgrade: $*"
}

is_sha() {
	printf '%s' "$1" | grep -Eq '^[0-9a-f]{40}$'
}

as_node() {
	runuser -u best-peer -- "$@"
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
'' | 0* | *[!0-9]*) refuse "the host's BEST_PEER_MEMBER_UPGRADE_BOUND is not a number of seconds from 60 to 1200: set it so on best-peer-member-upgrade.service" ;;
esac
[ "$bound" -ge 60 ] && [ "$bound" -le 1200 ] ||
	refuse "the host's BEST_PEER_MEMBER_UPGRADE_BOUND is not a number of seconds from 60 to 1200: set it so on best-peer-member-upgrade.service"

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
	install -m 0755 -o root -g root "$lib/before/best-peer" "$bin.new"
	mv -f "$bin.new" "$bin"
	install -m 0644 -o root -g root "$lib/before/best-peer-member.service" "$unit"
	install -m 0755 -o root -g root "$lib/before/best-peer-disk" "$helper_bin.new"
	mv -f "$helper_bin.new" "$helper_bin"
	install -m 0644 -o root -g root "$lib/before/best-peer-disk.socket" "$lib/before/best-peer-disk@.service" "$units/"
	[ -e "$lib/before/build" ] && install -m 0644 -o root -g root "$lib/before/build" "$conf/build"
	systemctl daemon-reload
	systemctl restart best-peer-disk.socket || true
	systemctl restart best-peer-member || true
	answer failed "$(printf '%s\n%s' "$failed" "$wanted" | grep -E '^[0-9a-f]{40}$')"
	forget pending accepted
	exit 1
}

rm -rf "$lib/before"
install -d -m 0700 -o root -g root "$lib/before"
cp -p "$bin" "$lib/before/best-peer"
cp -p "$unit" "$lib/before/best-peer-member.service"
cp -p "$helper_bin" "$lib/before/best-peer-disk"
cp -p "$units/best-peer-disk.socket" "$units/best-peer-disk@.service" "$lib/before/"
[ -e "$conf/build" ] && cp -p "$conf/build" "$lib/before/build"
forget accepted
answer pending "$wanted"
say "installing build $wanted, which the node asked for"
if ! BEST_PEER_MEMBER_RELEASES="$releases" sh "$tmp/install-member.sh" --build "$wanted"; then
	if cmp -s "$bin" "$lib/before/best-peer"; then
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
cat >"$tmp/best-peer-member-upgrade.service" <<'SERVICE'
[Unit]
Description=best-peer member upgrade, asked for by the node
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
ExecStart=/usr/local/lib/best-peer-member/upgrade
TimeoutStartSec=30min
SERVICE
cat >"$tmp/best-peer-member-upgrade.path" <<'PATH'
[Unit]
Description=best-peer member upgrade requests

[Path]
PathExists=/var/lib/best-peer-member/upgrade/wanted
Unit=best-peer-member-upgrade.service

[Install]
WantedBy=multi-user.target
PATH
install -m 0644 -o root -g root "$tmp/best-peer-member-upgrade.service" "$tmp/best-peer-member-upgrade.path" "$units/"

systemctl daemon-reload
systemctl enable best-peer-member >/dev/null 2>&1
systemctl enable best-peer-member-upgrade.path >/dev/null 2>&1
systemctl start best-peer-member-upgrade.path
systemctl enable best-peer-disk.socket >/dev/null 2>&1
systemctl restart best-peer-disk.socket

docker_conf=/etc/docker/daemon.json
downloads=8
if ! command -v dockerd >/dev/null 2>&1; then
	echo "Docker's settings are left as they are: dockerd is not on root's PATH, so $docker_conf may not be the file this Docker reads."
elif grep -q '"max-concurrent-downloads"' "$docker_conf" 2>/dev/null || systemctl cat docker 2>/dev/null | grep -Eq -- '--(max-concurrent-downloads|config-file)'; then
	echo "Docker's max-concurrent-downloads is left as Docker's own settings have it."
else
	case "$(cat "$docker_conf" 2>/dev/null | tr -d ' \t\r\n')" in
	'' | '{}') printf '{\n    "max-concurrent-downloads": %s\n}\n' "$downloads" >"$tmp/daemon.json" ;;
	*) awk -v n="$downloads" '!done && sub(/\{/, "{\n    \"max-concurrent-downloads\": " n ",") { done = 1 } { print }' "$docker_conf" >"$tmp/daemon.json" ;;
	esac
	if dockerd --validate --config-file "$tmp/daemon.json" >/dev/null 2>&1; then
		[ -e "$docker_conf" ] && cp -p "$docker_conf" "$docker_conf.before-best-peer"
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
if set_in_env BEST_PEER_MEMBER_DOOR && set_in_env BEST_PEER_MEMBER_ACCOUNT && set_in_env BEST_PEER_MEMBER_NODE &&
	{ set_in_env BEST_PEER_MEMBER_NODE_KEY || set_in_env BEST_PEER_MEMBER_ONBOARDING_TOKEN; }; then
	[ "$was_running" = yes ] && echo "Restarting best-peer-member: the orders it was running end as stopped."
	systemctl restart best-peer-member
	[ -e "$bin.previous" ] && echo "The build it replaced is kept as $bin.previous."
	sleep 5
	if ! systemctl is-active --quiet best-peer-member; then
		echo "best-peer member build $short is installed and did not stay up: journalctl -u best-peer-member -n 20 says why." >&2
		exit 1
	fi
	echo "best-peer member build $short is installed and running. Its log: journalctl -u best-peer-member -f"
	echo "It upgrades itself, while it runs no order, when its door says its account upgrades nodes automatically; what its installer did then: journalctl -u best-peer-member-upgrade"
else
	echo "best-peer member build $short is installed, and not started: $env_file needs the door, the node's account, its name and its key."
	echo "Edit it as root (BEST_PEER_MEMBER_DOOR, BEST_PEER_MEMBER_ACCOUNT, BEST_PEER_MEMBER_NODE, BEST_PEER_MEMBER_NODE_KEY as the door showed them), then: systemctl restart best-peer-member"
fi
exit 0
}

main "$@"
