# Shortcuts for project scripts. Run `make` to list them.
.PHONY: help vps-restore vps-snapshot-delete

help: ## List targets
	@awk -F':.*## ' '/^[a-z-]+:.*## / {printf "  %-22s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

vps-restore: ## Recreate the VPS from its newest snapshot
	./infra/hetzner/restore.sh

vps-snapshot-delete: ## Snapshot the VPS, then DELETE it
	./infra/hetzner/snapshot-delete.sh
