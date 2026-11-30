
# lakehouse-data-quality

> A lakehouse pipeline with a data quality framework, built on public Brazilian investment fund data (CVM).

Leia em português: [README.pt-BR.md](README.pt-BR.md)

## Why this project
Investment fund data feeds critical daily processes: NAV per share, net assets,
subscriptions and redemptions. Bad data here means bad decisions. This project
builds a pipeline that ingests, cleans and **validates** this data automatically.

## Data
Daily fund reports ("Informe Diário") from CVM, the Brazilian Securities Commission:
https://dados.cvm.gov.br/dataset/fi-doc-inf_diario
Licensed under the Open Database License (ODbL). Data files are not stored in this repository.

## Planned architecture
- **Bronze**: raw daily reports, as published by the source
- **Silver**: typed and deduplicated, one row per fund class per date
- **Gold**: metrics ready for analysis
- **Data quality**: validation rules written in YAML, with a results history table

## Stack
PySpark · Spark SQL · Databricks · Delta Lake · Git

## Roadmap
- [x] Repository and README
- [ ] Ingest CVM daily reports into bronze
- [ ] Silver layer: types, deduplication, keys
- [ ] Data quality rules in YAML
- [ ] Quality results history and alerts
- [ ] Performance tuning with before/after metrics

## About me
