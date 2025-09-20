.PHONY: up down seed core obs


core:
	cd compose && docker compose --profile core --env-file ../.env up -d --build


obs:
	cd compose && docker compose --profile observability --env-file ../.env up -d


up: core


down:
	cd compose && docker compose down -v


seed:
	OPENSEARCH_URL=http://localhost:9200 OPENSEARCH_INDEX=kb \
	python kb/seed_opensearch.py