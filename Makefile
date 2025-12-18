# Makefile for Data Quality Pipeline

.PHONY: help build up down logs clean test shell ollama-pull

help:
	@echo "Data Quality Pipeline - Docker + Ollama"
	@echo ""
	@echo "Available commands:"
	@echo "  make build         - Build Docker images"
	@echo "  make up            - Start all services"
	@echo "  make down          - Stop all services"
	@echo "  make logs          - View logs"
	@echo "  make run           - Run pipeline"
	@echo "  make test          - Run tests"
	@echo "  make shell         - Open shell in pipeline container"
	@echo "  make ollama-pull   - Pull Ollama model"
	@echo "  make clean         - Remove all containers and volumes"

build:
	docker-compose build

up:
	docker-compose up -d
	@echo "Services started. Use 'make logs' to view logs."

down:
	docker-compose down

logs:
	docker-compose logs -f

run:
	docker-compose run --rm data-quality python main.py

run-dry:
	docker-compose run --rm data-quality python main.py --dry-run

test:
	docker-compose run --rm data-quality pytest tests/ -v

shell:
	docker-compose run --rm data-quality /bin/bash

ollama-pull:
	docker exec -it dq_ollama ollama pull llama3.1:8b
	@echo "Model pulled successfully"

ollama-list:
	docker exec -it dq_ollama ollama list

clean:
	docker-compose down -v
	@echo "All containers and volumes removed"

clean-outputs:
	rm -rf outputs/reports/*.json
	rm -rf outputs/metrics/*.json
	rm -rf outputs/cleaned/*
	rm -rf outputs/quarantine/*
	@echo "Output directories cleaned"
