all: server client

server:
	go build -o server ./cmd/server

client:
	go build -o client ./cmd/client

test:
	go test -race ./...

clean:
	rm -f server client

re: clean all

.PHONY: all server client test clean re