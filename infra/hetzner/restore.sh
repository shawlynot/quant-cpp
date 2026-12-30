#!/usr/bin/env bash
# Recreate main-deb from its newest snapshot, on the same IPs.
# Adds every SSH key in the Hetzner project, so no root password is emailed or
# expired. Set HCLOUD_SSH_KEY to a key name to add only that one.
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
keys="${HCLOUD_SSH_KEY:-$(hcloud ssh-key list -o noheader -o columns=name)}"
[[ -n "$keys" ]] || { echo "no SSH key in the Hetzner project" >&2; exit 1; }
while read -r key; do args+=(--ssh-key "$key"); done <<<"$keys"

hcloud server create "${args[@]}"
