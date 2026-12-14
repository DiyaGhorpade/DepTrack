.PHONY: up down logs trigger report test psql

up:            ## build + start everything, Airflow UI on http://localhost:8080 (admin/admin)
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f airflow-scheduler

trigger:       ## run the pipeline now
	docker compose exec airflow-scheduler airflow dags trigger deptrack_pipeline

report:        ## top risky packages
	docker compose exec airflow-scheduler bash -c "cd /opt/airflow && python -m deptrack.cli report --limit 25"

psql:
	docker compose exec postgres psql -U airflow -d deptrack

test:
	python -m pytest -q
