#!/bin/sh
# Installs the newest release of windlet-node for this machine: the archive is taken from GitHub, checked against the
# release's SHA256SUMS, and the binary put where a windlet-node already is on the PATH, else in ~/.local/bin
# (WINDLET_NODE_INSTALL_DIR chooses another place over both). Run it again to upgrade: the binary is replaced where it
# is, the data folder (~/.windlet-node: the event log, the credentials, the certificate) is not touched, and a peer
# still running keeps the old binary until it is restarted.
#
#   curl -fsSL https://raw.githubusercontent.com/windlet-io/Windlet.Node/main/install.sh | sh
#
# WINDLET_NODE_VERSION=0.0.12 pins a release instead of the newest.
set -eu

repo="windlet-io/Windlet.Node"
if [ -n "${WINDLET_NODE_INSTALL_DIR:-}" ]; then
  dir="$WINDLET_NODE_INSTALL_DIR"; why="WINDLET_NODE_INSTALL_DIR"
elif found=$(command -v windlet-node 2>/dev/null) && [ -n "$found" ]; then
  dir=$(dirname "$found"); why="where windlet-node already is, on the PATH"
else
  dir="$HOME/.local/bin"; why="the default"
fi
case "$dir" in /*) ;; *) dir="$PWD/$dir" ;; esac   # absolute before the cd into the temp folder below
echo "Installing into $dir ($why)"
# Writable before anything is downloaded: a windlet-node that root or a package put on the PATH names a folder this user
# cannot write, and the refusal says what to set rather than dying on the install.
mkdir -p "$dir" 2>/dev/null || true
[ -d "$dir" ] && [ -w "$dir" ] || {
  echo "windlet-node: $dir is not writable by you ($why); rerun with WINDLET_NODE_INSTALL_DIR=<a folder you can write>, or with sudo to keep it there" >&2
  exit 1
}

os=$(uname -s)
arch=$(uname -m)
case "$arch" in
  x86_64|amd64) arch=x86_64 ;;
  arm64|aarch64) arch=aarch64 ;;
  *) echo "windlet-node: no release for $arch; build it with: cargo install --git https://github.com/$repo windlet-node" >&2; exit 1 ;;
esac
case "$os-$arch" in
  Linux-x86_64) target=x86_64-unknown-linux-gnu ;;
  Darwin-aarch64) target=aarch64-apple-darwin ;;
  *) echo "windlet-node: no release for $os on $arch yet (Linux x86_64 and macOS Apple silicon are built); build it with: cargo install --git https://github.com/$repo windlet-node" >&2; exit 1 ;;
esac

if [ -n "${WINDLET_NODE_VERSION:-}" ]; then
  base="https://github.com/$repo/releases/download/v$WINDLET_NODE_VERSION"
  archive="windlet-node-$WINDLET_NODE_VERSION-$target.tar.gz"
else
  base="https://github.com/$repo/releases/latest/download"
  archive="windlet-node-$target.tar.gz"
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
echo "Downloading $base/$archive"
curl -fsSL -o "$tmp/$archive" "$base/$archive" || {
  echo "windlet-node: $base/$archive could not be downloaded; the releases are at https://github.com/$repo/releases" >&2
  exit 1
}
curl -fsSL -o "$tmp/SHA256SUMS" "$base/SHA256SUMS" || {
  echo "windlet-node: $base/SHA256SUMS could not be downloaded; the releases are at https://github.com/$repo/releases" >&2
  exit 1
}
cd "$tmp"
expected=$(grep " \*\{0,1\}$archive\$" SHA256SUMS | awk '{print $1}')
[ -n "$expected" ] || { echo "windlet-node: $archive is not in SHA256SUMS" >&2; exit 1; }
if command -v sha256sum >/dev/null 2>&1; then
  actual=$(sha256sum "$archive" | awk '{print $1}')
else
  actual=$(shasum -a 256 "$archive" | awk '{print $1}')
fi
[ "$expected" = "$actual" ] || { echo "windlet-node: the checksum of $archive does not match SHA256SUMS" >&2; exit 1; }
tar xzf "$archive"
[ -f "windlet-node-$target/windlet-node" ] || {
  echo "windlet-node: $archive does not hold windlet-node-$target/windlet-node: a release older than the layout this script knows; pin a newer one" >&2
  exit 1
}
mkdir -p "$dir"
install -m 0755 "windlet-node-$target/windlet-node" "$dir/windlet-node"
version=$("$dir/windlet-node" --version) || {
  echo "windlet-node: $dir/windlet-node is installed but does not run on this machine; the Linux build needs glibc 2.35 or newer (\`ldd --version\` says yours); build it here with: cargo install --git https://github.com/$repo windlet-node" >&2
  exit 1
}
echo "Installed $version in $dir"
# The note is about this binary alone: a running windlet-node whose executable was $dir/windlet-node (now replaced, so the
# kernel marks the old one deleted). Where /proc is not there (macOS), no claim is made.
for p in $(pgrep -x windlet-node 2>/dev/null); do
  case "$(readlink "/proc/$p/exe" 2>/dev/null)" in
    "$dir/windlet-node"|"$dir/windlet-node (deleted)")
      echo "A peer (process $p) is running from here: it keeps the binary it started with until it is restarted."
      break ;;
  esac
done
case ":$PATH:" in
  *":$dir:"*) echo "Next: windlet-node (the README's 'Try it on your machine' says what to set first)" ;;
  *) echo "Add $dir to your PATH, then: windlet-node (the README's 'Try it on your machine' says what to set first)" ;;
esac
