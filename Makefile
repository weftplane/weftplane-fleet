BINS := weftplane-fleet weftplane-agent

.PHONY: all build test vet fmt proto clean

all: build

build:
	go build -o bin/ ./cmd/...

vet:
	go vet ./...

test: vet
	go test ./...

fmt:
	gofmt -l -w api agent cmd internal

# Requires protoc + protoc-gen-go + protoc-gen-connect-go (versions pinned to
# go.mod: protoc-gen-go v1.36.12, protoc-gen-connect-go v1.21.1):
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
#   go install connectrpc.com/connect/cmd/protoc-gen-connect-go@v1.21.1
proto:
	protoc -I api/proto \
		--go_out=. --go_opt=paths=import,module=github.com/weftplane/weftplane-fleet \
		--connect-go_out=. --connect-go_opt=paths=import,module=github.com/weftplane/weftplane-fleet \
		api/proto/controlstream/v1/controlstream.proto api/proto/fleetinternal/v1/fleetinternal.proto

clean:
	rm -rf bin/
