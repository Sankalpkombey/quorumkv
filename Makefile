# Make protoc find protoc-gen-go and protoc-gen-go-grpc in Go's bin folder.
GOBIN := $(shell go env GOPATH)/bin
export PATH := $(GOBIN):$(PATH)

PROTO_DIR := proto
PROTO_OUT := proto/kvpb

.PHONY: proto test

# Regenerate Go code from proto/kv.proto into proto/kvpb/.
proto:
	mkdir -p $(PROTO_OUT)
	protoc --proto_path=$(PROTO_DIR) \
		--go_out=$(PROTO_OUT) --go_opt=paths=source_relative \
		--go-grpc_out=$(PROTO_OUT) --go-grpc_opt=paths=source_relative \
		$(PROTO_DIR)/kv.proto

# Run all Go unit tests.
test:
	go test ./...
