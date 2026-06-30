#!/usr/bin/env bash
set -e

PROTO_DIR="."
OUTPUT_DIR="raft"

uv run python -m grpc_tools.protoc \
    --proto_path="${PROTO_DIR}" \
    --python_out="${OUTPUT_DIR}" \
    --grpc_python_out="${OUTPUT_DIR}" \
    --pyi_out="${OUTPUT_DIR}" \
    raft.proto

if [[ "$OSTYPE" == "darwin"* ]]; then
    sed -i '' 's/^import raft_pb2/from . import raft_pb2/' "${OUTPUT_DIR}/raft_pb2_grpc.py" 2>/dev/null || true
else
    sed -i 's/^import raft_pb2/from . import raft_pb2/' "${OUTPUT_DIR}/raft_pb2_grpc.py" 2>/dev/null || true
fi
