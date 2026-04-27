build:
	go build -o lync cmd/main.go

run:
	go run main.go

up:
	docker-compose up -d