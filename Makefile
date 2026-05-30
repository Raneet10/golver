.PHONY: build lint tidy

build:
	go build ./...

lint:
	golangci-lint run ./...

tidy:
	go mod tidy
