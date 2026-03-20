IMAGE_REPO ?= flxu/comfy-temporal-scheduler
IMAGE_TAG ?= latest

API_IMAGE := $(IMAGE_REPO)-scheduler-api:$(IMAGE_TAG)
WORKER_IMAGE := $(IMAGE_REPO)-scheduler-worker:$(IMAGE_TAG)
DISPATCHER_IMAGE := $(IMAGE_REPO)-scheduler-dispatcher:$(IMAGE_TAG)
NODE_AGENT_IMAGE := $(IMAGE_REPO)-node-agent:$(IMAGE_TAG)

.PHONY: proto proto-callback \
	build build-scheduler-worker build-node-agent build-scheduler-api build-scheduler-dispatcher \
	docker-build docker-build-scheduler-api docker-build-scheduler-worker docker-build-scheduler-dispatcher docker-build-node-agent \
	docker-push docker-push-scheduler-api docker-push-scheduler-worker docker-push-scheduler-dispatcher docker-push-node-agent \
	docker-pull docker-pull-scheduler-api docker-pull-scheduler-worker docker-pull-scheduler-dispatcher docker-pull-node-agent \
	k8s-apply k8s-delete k8s-restart-api k8s-restart-worker k8s-restart-dispatcher k8s-restart-comfy \
	k8s-logs-api k8s-logs-worker k8s-logs-dispatcher k8s-logs-node-agent k8s-logs-comfyui \
	k8s-storage-install k8s-storage-default k8s-storage-status

proto: proto-callback

proto-callback:
	@command -v protoc >/dev/null 2>&1 || { echo "protoc not found"; exit 1; }
	mkdir -p internal/gen/callbackpb
	protoc \
		--proto_path=protobuf/callback \
		--go_out=paths=source_relative:internal/gen/callbackpb \
		protobuf/callback/callback.proto

build: build-scheduler-worker build-node-agent build-scheduler-api build-scheduler-dispatcher

build-scheduler-worker:
	mkdir -p /data/apps/comfy-temporal-scheduler/bin
	go build -o /data/apps/comfy-temporal-scheduler/bin/scheduler-worker ./cmd/scheduler-worker/

build-node-agent:
	mkdir -p /data/apps/comfy-temporal-scheduler/bin
	go build -o /data/apps/comfy-temporal-scheduler/bin/node-agent ./cmd/node-agent/

build-scheduler-api:
	mkdir -p /data/apps/comfy-temporal-scheduler/bin
	go build -o /data/apps/comfy-temporal-scheduler/bin/scheduler-api ./cmd/scheduler-api/

build-scheduler-dispatcher:
	mkdir -p /data/apps/comfy-temporal-scheduler/bin
	go build -o /data/apps/comfy-temporal-scheduler/bin/scheduler-dispatcher ./cmd/scheduler-dispatcher/

docker-build: docker-build-scheduler-api docker-build-scheduler-worker docker-build-scheduler-dispatcher docker-build-node-agent

docker-build-scheduler-api:
	docker build \
		--build-arg SERVICE=scheduler-api \
		--build-arg START_SCRIPT=start-api-server.sh \
		-t $(API_IMAGE) .

docker-build-scheduler-worker:
	docker build \
		--build-arg SERVICE=scheduler-worker \
		--build-arg START_SCRIPT=start-scheduler-worker.sh \
		-t $(WORKER_IMAGE) .

docker-build-scheduler-dispatcher:
	docker build \
		--build-arg SERVICE=scheduler-dispatcher \
		--build-arg START_SCRIPT=start-dispatcher-server.sh \
		-t $(DISPATCHER_IMAGE) .

docker-build-node-agent:
	docker build \
		--build-arg SERVICE=node-agent \
		--build-arg START_SCRIPT=start-node-agent.sh \
		-t $(NODE_AGENT_IMAGE) .

docker-push: docker-push-scheduler-api docker-push-scheduler-worker docker-push-scheduler-dispatcher docker-push-node-agent

docker-push-scheduler-api:
	docker push $(API_IMAGE)

docker-push-scheduler-worker:
	docker push $(WORKER_IMAGE)

docker-push-scheduler-dispatcher:
	docker push $(DISPATCHER_IMAGE)

docker-push-node-agent:
	docker push $(NODE_AGENT_IMAGE)

docker-pull: docker-pull-scheduler-api docker-pull-scheduler-worker docker-pull-scheduler-dispatcher docker-pull-node-agent

docker-pull-scheduler-api:
	docker pull $(API_IMAGE)

docker-pull-scheduler-worker:
	docker pull $(WORKER_IMAGE)

docker-pull-scheduler-dispatcher:
	docker pull $(DISPATCHER_IMAGE)

docker-pull-node-agent:
	docker pull $(NODE_AGENT_IMAGE)

k8s-apply:
	kubectl apply -f kubernetes/

k8s-delete:
	kubectl delete -f kubernetes/ --ignore-not-found=true

k8s-restart-api:
	kubectl rollout restart deployment/scheduler-api -n comfy

k8s-restart-worker:
	kubectl rollout restart deployment/scheduler-worker -n comfy

k8s-restart-dispatcher:
	kubectl rollout restart deployment/scheduler-dispatcher -n comfy

k8s-restart-comfy:
	kubectl rollout restart statefulset/comfy-stack -n comfy

k8s-logs-api:
	kubectl logs -f deployment/scheduler-api -n comfy

k8s-logs-worker:
	kubectl logs -f deployment/scheduler-worker -n comfy

k8s-logs-dispatcher:
	kubectl logs -f deployment/scheduler-dispatcher -n comfy

k8s-logs-node-agent:
	kubectl logs -f statefulset/comfy-stack -c node-agent -n comfy

k8s-logs-comfyui:
	kubectl logs -f statefulset/comfy-stack -c comfyui -n comfy

k8s-storage-install:
	kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/master/deploy/local-path-storage.yaml

k8s-storage-default:
	kubectl patch storageclass local-path \
		-p '{"metadata": {"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'

k8s-storage-status:
	kubectl get pods -n local-path-storage
	kubectl get storageclass
	kubectl get pvc -n comfy