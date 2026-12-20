# Proiect Big Data – P3 New York Taxi

Scenariu Big Data pentru achiziția, stocarea și analiza datelor despre cursele taxiurilor galbene din New York (NYC TLC Trip Record Data).

## Date
- **Sursa:** https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- **Perioada:** ianuarie–iunie 2024 și ianuarie–iunie 2025 (înainte și după introducerea taxei de congestie din Manhattan, ianuarie 2025)
- **Fișiere:** 12 fișiere Parquet (Yellow Taxi) + `taxi_zone_lookup.csv`

## Tehnologii
- Python 3.12 (urllib) – colectarea datelor
- Apache Spark 3.5 (PySpark) – pregătirea datelor
- Java 17 – necesar pentru rularea Apache Spark

## Obiective
| Obiectiv | Descriere | Fișier | Status |
|---|---|---|---|
| O1 | Colectarea și pregătirea datelor | `o1_colectare_pregatire.py` | ✅ Finalizat |
| O2 | Stocarea datelor (Apache Hive) | – | În lucru |
| O3 | Analiza datelor | – | Urmează |

## Rezultate O1
- Înregistrări brute: **44.415.477**
- Înregistrări curate: **40.419.584** (9% eliminate)
- Ieșire: Parquet partiționat pe an și lună

## Rulare
    python3 -m venv .venv
    source .venv/bin/activate
    pip install -r requirements.txt
    python o1_colectare_pregatire.py

Datele nu sunt incluse în repository; se descarcă automat la rulare.
