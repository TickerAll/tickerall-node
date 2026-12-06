#!/bin/sh
# Regenerates gen/ from ../../proto. Needs protoc (or `python -m grpc_tools.protoc`),
# protoc-gen-go and protoc-gen-go-grpc on PATH:
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
#   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
set -eu
cd "$(dirname "$0")"
PROTOC=${PROTOC:-protoc}
M="Mtickerall/node/v1/node.proto=tickerall-node-quickstart/gen/tickerall/node/v1;nodev1"
$PROTOC -I ../../proto \
  --go_out=. --go_opt=module=tickerall-node-quickstart --go_opt="$M" \
  --go-grpc_out=. --go-grpc_opt=module=tickerall-node-quickstart --go-grpc_opt="$M" \
  tickerall/node/v1/node.proto
