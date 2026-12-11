CLUSTER_NAME := delta-pulse-demo
IMAGE_NAME   := delta-pulse:0.1.0
NAMESPACE    := data-platform
KUBECONFIG   := ./.kubeconfig
KUBECTL      := kubectl --kubeconfig $(KUBECONFIG)
MINIO_IMAGE  := $(shell grep -m1 'image: .*minio' k8s/minio.yaml | awk '{print $$2}')
SRC          := Dockerfile pyproject.toml $(shell find delta_pulse scripts -name '*.py')
STAMP_DIR    := .stamps
SEED_BATCHES   ?= 24
ORDERS_BATCHES ?= 15

.PHONY: help up cluster-create build load deploy create-bucket seed seed-new-table force-kill-delta-pulse redeploy-delta-pulse crash-recovery-test logs port-forward status metrics down

help: ## Show available Delta-Pulse demo commands
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-18s\033[0m %s\n", $$1, $$2}'

up: ## End-to-end setup (parallel, idempotent; rebuilds/reloads only when sources change)
	@$(MAKE) -j2 cluster-create build
	@$(MAKE) load deploy

cluster-create: ## Create the local KinD cluster using an isolated ./.kubeconfig
	@if kind get clusters 2>/dev/null | grep -qx $(CLUSTER_NAME); then \
		echo "Cluster $(CLUSTER_NAME) already exists, reusing"; \
		kind export kubeconfig --name $(CLUSTER_NAME) --kubeconfig $(KUBECONFIG); \
	else \
		kind create cluster --config k8s/kind-config.yaml --kubeconfig $(KUBECONFIG) --wait 0s; \
	fi

build: $(STAMP_DIR)/build ## Build the Docker image (skipped if sources unchanged)

$(STAMP_DIR)/build: $(SRC)
	@mkdir -p $(STAMP_DIR)
	DOCKER_BUILDKIT=1 docker build -t $(IMAGE_NAME) .
	@touch $@

load: build ## Load images into KinD (skipped if already loaded and unchanged)
	@if [ ! -f $(STAMP_DIR)/load ] || [ $(STAMP_DIR)/build -nt $(STAMP_DIR)/load ] || ! docker exec $(CLUSTER_NAME)-control-plane crictl images 2>/dev/null | grep -q 'delta-pulse'; then \
		kind load docker-image $(IMAGE_NAME) --name $(CLUSTER_NAME) && touch $(STAMP_DIR)/load && \
		$(KUBECTL) rollout restart deployment/delta-pulse -n $(NAMESPACE) 2>/dev/null || true; \
	else echo "delta-pulse image already loaded"; fi
	@if ! docker exec $(CLUSTER_NAME)-control-plane crictl images 2>/dev/null | grep -q minio; then \
		docker image inspect $(MINIO_IMAGE) >/dev/null 2>&1 || docker pull $(MINIO_IMAGE); \
		kind load docker-image $(MINIO_IMAGE) --name $(CLUSTER_NAME); \
	else echo "minio image already loaded"; fi

deploy: ## Deploy MinIO, create the lakehouse bucket, then deploy Delta-Pulse
	$(KUBECTL) apply -f k8s/minio.yaml
	$(KUBECTL) rollout status deployment/minio -n $(NAMESPACE) --timeout=120s
	$(MAKE) create-bucket
	$(KUBECTL) apply -f k8s/delta-pulse.yaml
	$(KUBECTL) rollout status deployment/delta-pulse -n $(NAMESPACE) --timeout=120s

create-bucket: ## Create the 'lakehouse' bucket in MinIO (idempotent)
	@$(KUBECTL) run create-bucket -n $(NAMESPACE) --rm -i --restart=Never \
		--image=$(IMAGE_NAME) --image-pull-policy=IfNotPresent \
		--env="AWS_ENDPOINT_URL=http://minio.$(NAMESPACE).svc.cluster.local:9000" \
		-- python scripts/create_bucket.py --bucket lakehouse 2>&1 | grep -v '^pod ' || true

seed: ## Run the micro-batch streaming seeder inside KinD (events table)
	$(KUBECTL) run seeder -n $(NAMESPACE) --rm -it --restart=Never \
		--image=$(IMAGE_NAME) \
		--env="AWS_ENDPOINT_URL=http://minio.$(NAMESPACE).svc.cluster.local:9000" \
		-- python scripts/seed_table.py --batches $(SEED_BATCHES) --delay 0.3

seed-new-table: ## Seed a brand-new 'orders' table to test S3 prefix auto-discovery
	$(KUBECTL) run seeder-orders -n $(NAMESPACE) --rm -it --restart=Never \
		--image=$(IMAGE_NAME) \
		--env="AWS_ENDPOINT_URL=http://minio.$(NAMESPACE).svc.cluster.local:9000" \
		-- python scripts/seed_table.py --uri s3://lakehouse/orders --batches $(ORDERS_BATCHES) --delay 0.3

logs: ## Stream live Delta-Pulse compaction logs
	watch "$(KUBECTL) logs deployment/delta-pulse -n $(NAMESPACE) --tail 10| sed G"

port-forward: ## Forward Delta-Pulse (8080) & MinIO (9000/9001) to localhost
	@trap 'kill 0' EXIT; \
	$(KUBECTL) port-forward svc/delta-pulse -n $(NAMESPACE) 8080:8080 & \
	$(KUBECTL) port-forward svc/minio -n $(NAMESPACE) 9000:9000 9001:9001 & \
	wait

status: ## Query live table and partition fragmentation status (requires port-forward)
	curl -s http://localhost:8080/tables | python3 -m json.tool

metrics: ## View Prometheus metrics from the Control Plane (requires port-forward)
	curl -s http://localhost:8080/metrics | grep deltapulse_

force-kill-delta-pulse: ## Delete the Delta-Pulse deployment (nothing restarts it); write data, then run redeploy-delta-pulse
	$(KUBECTL) delete deployment/delta-pulse -n $(NAMESPACE) --grace-period=0 --force --ignore-not-found
	@echo "Delta-Pulse is down. Write data with 'make seed', then 'make redeploy-delta-pulse'."

redeploy-delta-pulse: ## Redeploy Delta-Pulse and show how it recovers from its last saved state
	$(KUBECTL) apply -f k8s/delta-pulse.yaml
	$(KUBECTL) rollout status deployment/delta-pulse -n $(NAMESPACE) --timeout=120s
	@for i in $$(seq 1 30); do \
		$(KUBECTL) logs deployment/delta-pulse -n $(NAMESPACE) 2>/dev/null | grep -q 'Bootstrap finished' && break; sleep 1; \
	done; \
	$(KUBECTL) logs deployment/delta-pulse -n $(NAMESPACE) | grep -E 'starting|Restored|Rescanned|Caught up|Bootstrap|Registered|Compaction' || true

crash-recovery-test: force-kill-delta-pulse ## Kill Delta-Pulse, write new batches while it is down, redeploy and watch catch-up
	$(KUBECTL) run seeder-down -n $(NAMESPACE) --rm -i --restart=Never \
		--image=$(IMAGE_NAME) --image-pull-policy=IfNotPresent \
		--env="AWS_ENDPOINT_URL=http://minio.$(NAMESPACE).svc.cluster.local:9000" \
		-- python scripts/seed_table.py --batches 5 --delay 0.2
	@$(MAKE) redeploy-delta-pulse

down: ## Tear down the KinD cluster and remove local ./.kubeconfig
	kind delete cluster --name $(CLUSTER_NAME)
	rm -rf $(KUBECONFIG) $(STAMP_DIR)
