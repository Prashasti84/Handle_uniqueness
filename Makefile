.PHONY: run test race integration demo

run:
	go run ./cmd/server

test:
	go test ./...

race:
	go test -race -count=1 ./...

# Needs Redis on :6379 and DynamoDB Local (or moto_server) on :8000
integration:
	REDIS_ADDR=localhost:6379 DYNAMO_ENDPOINT=http://localhost:8000 \
	AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test go test -count=1 -v ./internal/bloom ./internal/store

# Start the server with `go run ./cmd/server -no-rate-limit` first
demo:
	go run ./cmd/racedemo -n 300 -username speedy
