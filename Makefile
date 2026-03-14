.PHONY: proto proto-callback

proto: proto-callback

proto-callback:
	@command -v protoc >/dev/null 2>&1 || { echo "protoc not found"; exit 1; }
	mkdir -p internal/gen/callbackpb
	protoc \
		--proto_path=protobuf/callback \
		--go_out=paths=source_relative:internal/gen/callbackpb \
		protobuf/callback/callback.proto

.PHONY: proto proto-callback build build-scheduler-worker build-node-agent build-scheduler-api

proto: proto-callback

proto-callback:
	@command -v protoc >/dev/null 2>&1 || { echo "protoc not found"; exit 1; }
	mkdir -p internal/gen/callbackpb
	protoc \
		--proto_path=protobuf/callback \
		--go_out=paths=source_relative:internal/gen/callbackpb \
		protobuf/callback/callback.proto

build: build-scheduler-worker build-node-agent build-scheduler-api

build-scheduler-worker:
	mkdir -p /data/apps/comfy-temporal-scheduler/bin
	go build -o /data/apps/comfy-temporal-scheduler/bin/scheduler-worker ./cmd/scheduler-worker/

build-node-agent:
	mkdir -p /data/apps/comfy-temporal-scheduler/bin
	go build -o /data/apps/comfy-temporal-scheduler/bin/node-agent ./cmd/node-agent/

build-scheduler-api:
	mkdir -p /data/apps/comfy-temporal-scheduler/bin
	go build -o /data/apps/comfy-temporal-scheduler/bin/scheduler-api ./cmd/scheduler-api/