.PHONY: install run ingest transform report test docs clean
install:   ; pip install -r requirements-dev.txt
run:       ; python -m pipeline.run all
ingest:    ; python -m pipeline.run ingest
transform: ; python -m pipeline.run transform
report:    ; python -m pipeline.run report
test:      ; pytest -v
docs:      ; cd transform && WAREHOUSE_PATH=../data/warehouse.duckdb dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir .
clean:     ; rm -rf data transform/target transform/logs
