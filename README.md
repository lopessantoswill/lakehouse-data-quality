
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
- **Silver**: typed and deduplicated, one row per fund class per date (one per subclass, when the class has subclasses)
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
I work on the transfer agency side of investment funds: unit holders, subscriptions, redemptions and NAV per share. Publishing the daily NAV is critical: it is a regulatory requirement and is consumed by investors, the market and partners.

I started in financial markets in IT support, moved on to supporting back-office systems for brokerage firms, and today I am a fund processing specialist focused on transfer agency: *come-cotas* (Brazil's semiannual tax withholding on fund holdings) and regulatory compliance for private equity funds (FIPs).

Over the past year, I built tools in Python, Flask and SQLite to validate the processed NAV and streamline its delivery to the market.

In this repository, I ingest CVM's daily fund reports and organize them into bronze, silver and gold layers (medallion architecture), with a focus on data quality.