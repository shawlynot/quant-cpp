#!/usr/bin/env bash
# Snapshot main-deb, then delete it to stop paying for it. The public IPs are
# kept. restore.sh brings it back.
set -euo pipefail

SERVER=main-deb
server="$(hcloud server describe "$SERVER" -o json)"

# restore.sh only brings back type, location, IPs and firewalls.
jq -e '(.private_net + .volumes | length) == 0 and .placement_group == null and .backup_window == null' \
  <<<"$server" >/dev/null ||
  { echo "$SERVER has a network, volume, placement group or backups; not handled" >&2; exit 1; }

# Settings restore.sh needs are stored as labels on the snapshot.
labels="$(jq -r '
  "type=\(.server_type.name)",
  "location=\(.location.name)",
  "ipv4=\(.public_net.ipv4.id)",
  "ipv6=\(.public_net.ipv6.id)",
  "firewalls=\([.public_net.firewalls[].id] | join("_"))"' <<<"$server")"
args=(--label "snapshot-of=$SERVER")
for label in $labels; do args+=(--label "$label"); done

hcloud server shutdown --wait --wait-timeout 5m "$SERVER"
hcloud server create-image --type snapshot --description "$SERVER" "${args[@]}" "$SERVER"

# Stop the IPs being deleted along with the server.
for ip in $(jq -r '.public_net | .ipv4.id, .ipv6.id' <<<"$server"); do
  hcloud primary-ip update --auto-delete=false "$ip"
done
hcloud server delete "$SERVER"

# Keep the two newest snapshots; each is billed.
for old in $(hcloud image list --type snapshot --selector "snapshot-of=$SERVER" -o json |
  jq -r 'sort_by(.created) | reverse | .[2:][].id'); do
  hcloud image delete "$old"
done
