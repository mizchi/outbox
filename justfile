check:
    go test ./...
    go vet ./...

build:
    CGO_ENABLED=0 go build -trimpath -o outbox .

release-build version:
    sh scripts/build_release.sh "{{version}}"
