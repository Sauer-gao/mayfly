#!/bin/bash
# Makes this computer a virtax cluster of one with mayfly on it, from nothing: installs virtax over SSH to itself, builds
# mayfly, serves the guest service's image, and starts the daemon. What a client needs is then in ~/mayfly.env.
#
# For an x86-64 Ubuntu 26.04 with KVM that is thrown away afterwards, such as one of GitHub's runners. It installs
# packages, lets this user in over SSH, and hands the computer's virtual machines to virtax.
set -euo pipefail
cd "$(dirname "$0")/.."
version=${VIRTAX_VERSION:-0.1.21} # what mayfly was built and tested with
releases=https://storage.googleapis.com/virtax-releases/releases/$version
say() { printf '\n== %s (%s s)\n' "$*" "$SECONDS"; }
stop() { echo "$*" >&2; exit 1; }

if [ "${CI:-}" != true ]; then
    read -rp "This installs virtax $version on this computer, which it should have to itself. Go on? [y/N] " yes || true
    [ "${yes:-}" = y ] || exit 1
fi
[ "$(uname -m)" = x86_64 ] || stop "mayfly was not tried on $(uname -m)"
sudo modprobe kvm_intel 2> /dev/null || sudo modprobe kvm_amd 2> /dev/null || true
[ -e /dev/kvm ] || stop "there is no /dev/kvm"

say "Room"
# virtax leaves 20 GB of the disk alone. A runner's disk is full of tools that this does not use.
if [ "${RUNNER_ENVIRONMENT:-}" = github-hosted ]; then
    sudo rm -rf /usr/local/lib/android /usr/share/dotnet /usr/share/swift /opt/ghc /usr/local/.ghcup /opt/hostedtoolcache/CodeQL
fi
free=$(df --output=avail -BG /var/lib | tr -dc 0-9)
echo "$free GB of the disk are free"
[ "$free" -ge 36 ] || stop "that is too little: this takes 36"

say "Packages"
need=(musl-tools openssh-server jq zip curl)
command -v aws > /dev/null || need+=(awscli)
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive NEEDRESTART_SUSPEND=1 apt-get install -y -qq --no-install-recommends "${need[@]}" > /dev/null
aws --version

say "mayfly"
target=x86_64-unknown-linux-musl
rustup toolchain install stable --profile minimal --target $target --no-self-update > /dev/null
cargo +stable build --release --locked --target $target
(cd examples/bare && cargo +stable build --release --target $target)
sudo install -m 755 target/$target/release/mayfly target/$target/release/mayfly-runtime /usr/local/bin/

say "The registry with the guest service's image"
read -r card ip < <(ip -j route get 1.1.1.1 | jq -r '.[0] | "\(.dev) \(.prefsrc)"')
sudo systemd-run -q --unit mayfly-registry /usr/local/bin/mayfly registry --runtime /usr/local/bin/mayfly-runtime --listen "$ip:5000"

say "virtax $version"
sudo systemctl start ssh
install -d -m 700 ~/.ssh
[ -f ~/.ssh/id_ed25519 ] || ssh-keygen -q -t ed25519 -N '' -f ~/.ssh/id_ed25519
cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys
chmod go-w ~
ssh-keyscan -H "$ip" >> ~/.ssh/known_hosts 2> /dev/null
ssh -n -o BatchMode=yes "$USER@$ip" 'sudo -n true' || stop "$USER cannot use SSH to this computer, or sudo without a password"
mkdir -p ~/virtax
(
    cd ~/virtax
    curl -fsSLO --retry 5 "$releases/virtax-install-linux-x86_64"
    curl -fsSL --retry 5 "$releases/SHA256SUMS" | grep ' virtax-install-linux-x86_64$' | sha256sum -c
    chmod +x virtax-install-linux-x86_64
    ./virtax-install-linux-x86_64 init --example single-node
    sed -i "s/ubuntu@192\.0\.2\.10/$USER@$ip/; s/192\.0\.2\.10/$ip/g; s/^outside = .*/outside = \"$card\"/
        s/^version = .*/version = \"$version\"/; s/^size = \"64GiB\"/size = \"$((free - 24))GiB\"/" cluster.toml
    cat >> cluster.toml << TOML

[[cluster.guest_services]]
name = "mayfly"
image = "$ip:5000/mayfly/runtime:0.1.0"
command = ["/bin/mayfly-runtime"]
hooks = ["after-start-from-point"]
TOML
    ./virtax-install-linux-x86_64 up cluster.toml < /dev/null
    # vx, to look into machines with.
    curl -fsSLO --retry 5 "$releases/vx-linux-x86_64.tar.gz"
    curl -fsSL --retry 5 "$releases/SHA256SUMS" | grep ' vx-linux-x86_64.tar.gz$' | sha256sum -c
    tar xzf vx-linux-x86_64.tar.gz
    sudo install -m 755 "$(find . -name vx -type f | head -1)" /usr/local/bin/vx
)

say "The daemon"
key=$(cat ~/virtax/.virtax-state/api-key) id=ci secret=$(openssl rand -hex 20)
sudo systemd-run -q --unit mayfly --setenv=VIRTAX_API="$ip" --setenv=VIRTAX_API_KEY="$key" \
    --setenv=MAYFLY_ACCESS_KEY_ID=$id --setenv=MAYFLY_SECRET_ACCESS_KEY="$secret" /usr/local/bin/mayfly serve --urls
(
    umask 077
    cat > ~/mayfly.env << ENV
export AWS_ENDPOINT_URL_LAMBDA=http://127.0.0.1:9000 AWS_DEFAULT_REGION=local AWS_PAGER=""
export AWS_ACCESS_KEY_ID=$id AWS_SECRET_ACCESS_KEY=$secret
export VIRTAX_API=$ip VIRTAX_API_KEY=$key
ENV
)
for _ in $(seq 60); do curl -sf http://127.0.0.1:9000/healthz && break; sleep 1; done
curl -sf http://127.0.0.1:9000/healthz > /dev/null || { sudo journalctl -u mayfly -u mayfly-registry --no-pager | tail -30; stop "mayfly does not answer"; }
say "Ready:  . ~/mayfly.env"
