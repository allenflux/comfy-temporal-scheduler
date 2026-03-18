.PHONY: proto proto-callback \
	build build-scheduler-worker build-node-agent build-scheduler-api build-scheduler-dispatcher \
	docker-build docker-build-scheduler-api docker-build-scheduler-worker docker-build-scheduler-dispatcher docker-build-node-agent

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
		-t comfy-scheduler-api:latest .

docker-build-scheduler-worker:
	docker build \
		--build-arg SERVICE=scheduler-worker \
		--build-arg START_SCRIPT=start-scheduler-worker.sh \
		-t comfy-scheduler-worker:latest .

docker-build-scheduler-dispatcher:
	docker build \
		--build-arg SERVICE=scheduler-dispatcher \
		--build-arg START_SCRIPT=start-dispatcher-server.sh \
		-t comfy-scheduler-dispatcher:latest .

docker-build-node-agent:
	docker build \
		--build-arg SERVICE=node-agent \
		--build-arg START_SCRIPT=start-node-agent.sh \
		-t comfy-node-agent:latest .