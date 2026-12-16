#!/usr/bin/env bash
set -euo pipefail

# Build static armv7 binary and deploy to the EC21 box over USB SSH.
# Usage: ./deploy.sh [--enable]
#   --enable   also start gps-tag-box at boot (rc-update add gps-tag-box default)
# EC21_HOST overrides the target (default root@10.42.0.2).

host="${EC21_HOST:-root@10.42.0.2}"
enable=no
for arg in "$@"; do
	case "$arg" in
	--enable) enable=yes ;;
	*)
		echo "usage: ./deploy.sh [--enable]" >&2
		exit 2
		;;
	esac
done

target="armv7-unknown-linux-musleabihf"
cargo build --release --target "$target"
bin="target/$target/release/gps-tag-box"

ssh_box() {
	ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR "$host" "$@"
}

echo "copying gps-tag-box to $host"
ssh_box "sh -eu -c 'mkdir -p /usr/local/bin /data/gps-tag-box && cat > /usr/local/bin/gps-tag-box.new && chmod 755 /usr/local/bin/gps-tag-box.new'" \
	<"$bin"
ssh_box "sh -eu -c 'cat > /etc/init.d/gps-tag-box && chmod 755 /etc/init.d/gps-tag-box'" <service/gps-tag-box.initd
ssh_box "sh -eu -c '[ -e /etc/conf.d/gps-tag-box ] || cat > /etc/conf.d/gps-tag-box'" <service/gps-tag-box.confd

# shellcheck disable=SC2029
ssh_box "sh -eu -c '
mv /usr/local/bin/gps-tag-box.new /usr/local/bin/gps-tag-box
if [ \"$enable\" = yes ]; then rc-update add gps-tag-box default; fi
if rc-service gps-tag-box status >/dev/null 2>&1; then
	rc-service gps-tag-box restart
elif rc-update show default | grep -q gps-tag-box; then
	rc-service gps-tag-box start
else
	echo \"installed; run: rc-service gps-tag-box start (or re-run with --enable)\"
fi
'"
