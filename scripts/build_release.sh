#!/bin/sh
set -eu

version=${1:?Pass the release version}
mkdir -p dist
for os in linux darwin; do
  for arch in amd64 arm64; do
    CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -trimpath \
      -ldflags "-s -w -X main.version=$version" -o "dist/outbox-$os-$arch" .
  done
done
(
  cd dist
  shasum -a 256 outbox-linux-amd64 outbox-linux-arm64 outbox-darwin-amd64 outbox-darwin-arm64 > SHA256SUMS
)
