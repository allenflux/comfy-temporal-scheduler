.PHONY: proto proto-callback

proto: proto-callback

proto-callback:
	@command -v protoc >/dev/null 2>&1 || { echo "protoc not found"; exit 1; }
	mkdir -p internal/gen/callbackpb
	protoc \
		--proto_path=protobuf/callback \
		--go_out=paths=source_relative:internal/gen/callbackpb \
		protobuf/callback/callback.proto