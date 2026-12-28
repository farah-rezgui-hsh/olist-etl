# Olist ETL Pipeline – Classic ETL + Data Warehouse

Abschlussprojekt im Kurs Data Engineering (BIS-266), Hochschule Hannover, Prof. Dr. Suat Can.
Autorin: Farah Rezgui (Matrikelnummer 1735115)

Gruppenthema: Key-Value Store & relational – Muster: Classic ETL + Data Warehouse – Use Case: Olist (Brazilian E-Commerce)

## Was die Pipeline macht

1. **Replay** liefert die Olist-Daten Woche für Woche in `data/landing` (eine Woche pro Minute, ca. 1 % absichtlich fehlerhafte Zeilen).
2. **Airflow** startet alle zwei Minuten den DAG `olist_etl`: neue Wochen finden, mit pandas bereinigen (Extract + Transform), in PostgreSQL laden, 13 Datenqualitätschecks, Sternschema im Schema `mart` aktualisieren, Kennzahlen nach Redis schreiben.
3. **Grafana** zeigt Business-KPIs und das Monitoring der Pipeline.

| Dienst | Aufgabe | Adresse |
|---|---|---|
| PostgreSQL 18 | Data Warehouse (Schemas staging, mart, etl, quality) | localhost:5433 |
| Redis 8 | Key-Value-Cache für Dashboard und Abfragen | localhost:6379 |
| Airflow 3 | Orchestrierung | http://localhost:8080 |
| Grafana 12 | Dashboard | http://localhost:3000 (admin / admin) |

## Voraussetzungen

- Docker Desktop (mit Docker Compose v2), mindestens 4 GB Arbeitsspeicher für Docker
- Olist-Datensatz von Kaggle: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce - alle 9 CSV-Dateien nach `data/raw/` entpacken

## Start (ein Befehl)

    docker compose up -d --build

Danach läuft alles von selbst: Nach wenigen Minuten erscheinen die ersten Wochen in Airflow und im Dashboard.
Das Dashboard liegt in `grafana/olist-dashboard.json` (Grafana: Dashboards, New, Import).

Alles zurücksetzen: `docker compose down -v`, danach `data/landing` und `data/state` leeren.

## Fehler testen (Recovery)

    New-Item data\chaos\fail_load_mart       # nächster Lauf schlägt fehl
    Remove-Item data\chaos\fail_load_mart    # nächster Lauf lädt die Woche nach

## Messung

    docker compose exec -e BENCH_N=200 airflow python -m olist_etl.benchmark

Schreibt End-to-End-Laufzeit, Freshness, Datenqualitätsprobleme und den Vergleich PostgreSQL vs. Redis nach `results/`.
Messungen im Bericht: `results/*_A_normal.md` (Normalbetrieb) und `results/*_B_fullload.md` (kompletter Datensatz).

## Ordner

    airflow/      Dockerfile und DAG
    pipeline/     Python-Code der Pipeline (olist_etl)
    postgres/     init.sql: legt Schemas und Tabellen an
    grafana/      Datenquellen und Dashboard
    data/         raw (Kaggle), landing (Replay), state, chaos
    results/      Messergebnisse

Hinweis: Passwörter stehen im Klartext und Airflow läuft im Standalone-Modus, nur für die Laborumgebung gedacht.

Datensatz: Olist (2018), Brazilian E-Commerce Public Dataset by Olist, Kaggle, Lizenz CC BY-NC-SA 4.0.
