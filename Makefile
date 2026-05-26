.PHONY: up down test bench lint load-test produce

up:
	docker compose up --build -d

down:
	docker compose down -v

test:
	go test ./... -v -race

bench:
	go test ./internal/aggregator/... -bench=. -benchmem -benchtime=5s

lint:
	golangci-lint run ./...

load-test:
	hey -n 100000 -c 200 -q 0 'http://localhost:8080/top?limit=10'

produce:
	docker compose exec -T kafka bash -lc 'for i in $$(seq 1 10000); do printf "%s\n" "{\"query_norm\":\"кроссовки nike\",\"user_id\":\"u_$$i\",\"session_id\":\"s_$$i\",\"ip\":\"213.87.0.$$((i%255))\",\"timestamp_ms\":$$(date +%s000)}"; done | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic search-events'
