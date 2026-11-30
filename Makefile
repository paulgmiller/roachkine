.PHONY: build test image
build:
	CGO_ENABLED=0 go build -trimpath -o bin/roachkine .
test:
	go test ./...
image:
	docker build -t roachkine:local .
