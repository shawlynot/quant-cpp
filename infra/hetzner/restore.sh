#!/usr/bin/env bash
# Recreate main-deb from its newest snapshot, on the same IPs.
# Set HCLOUD_SSH_KEY to a key name to avoid an emailed root password.
set -euo pipefail

SERVER=main-deb
snapshot="$(hcloud image list --type snapshot --selector "snapshot-of=$SERVER" -o json |
  jq -e 'sort_by(.created) | last')" || { echo "no snapshot of $SERVER" >&2; exit 1; }
label() { jq -r ".labels.$1" <<<"$snapshot"; }

args=(--name "$SERVER" --image "$(jq -r .id <<<"$snapshot")"
  --type "$(label type)" --location "$(label location)"
  --primary-ipv4 "$(label ipv4)" --primary-ipv6 "$(label ipv6)")
firewalls="$(label firewalls)"
for firewall in ${firewalls//_/ }; do args+=(--firewall "$firewall"); done
[[ -z "${HCLOUD_SSH_KEY:-}" ]] || args+=(--ssh-key "$HCLOUD_SSH_KEY")

hcloud server create "${args[@]}"
