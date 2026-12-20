# Proiect: P3 – New York Taxi (NYC TLC Trip Record Data)

## Obiectivul 1 – Colectarea și pregătirea datelor

Pentru proiect am ales datele NYC TLC despre cursele taxiurilor galbene din New York, pentru perioadele ianuarie–iunie 2024 și ianuarie–iunie 2025, în total 12 fișiere Parquet, la care se adaugă tabelul de zone `taxi_zone_lookup.csv`. Am selectat aceleași luni din doi ani consecutivi pentru a putea compara perioada dinainte și de după introducerea taxei de congestie din Manhattan, în ianuarie 2025.

Implementarea a fost realizată local, în VS Code, folosind Python 3.12 într-un mediu virtual și Apache Spark 3.5 (PySpark).

Colectarea datelor s-a făcut automat, prin descărcarea fișierelor cu biblioteca Python `urllib`. Pregătirea a fost realizată cu Apache Spark: fișierele lunare au fost aduse la o schemă comună, deoarece tipurile unor coloane diferă de la o lună la alta. Apoi datele au fost curățate prin eliminarea duplicatelor, a curselor din afara perioadei analizate și a valorilor imposibile (durată, distanță, tarif, viteză, număr de pasageri, zone necunoscute).

Setul de date a fost completat cu atribute derivate (viteză medie, procent de bacșiș, tip de plată, oră, zi a săptămânii) și cu numele zonelor de plecare și destinație, prin integrarea tabelului de zone. La final a fost generat un raport de calitate.

Din cele **44.415.477** de înregistrări inițiale au rămas **40.419.584** (9% eliminate). Acestea sunt salvate în format Parquet, partiționate pe an și lună.
