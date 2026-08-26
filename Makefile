BINARY := msgindex
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
LDFLAGS := -ldflags "-X main.Version=$(VERSION)"

.PHONY: build install clean run tidy test verify

build:
	go build $(LDFLAGS) -o $(BINARY) ./cmd/msgindex

install:
	@echo "==> Installing $(BINARY)"
	@go install $(LDFLAGS) ./cmd/msgindex

run: build
	./$(BINARY)

clean:
	rm -f $(BINARY)
	go clean

tidy:
	go mod tidy

test:
	go test ./...

verify: tidy build test
