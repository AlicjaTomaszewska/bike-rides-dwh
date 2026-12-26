# Divvy Bike Rides – hurtownia danych na GCP

Projekt hurtowni danych dla systemu rowerów miejskich **Divvy (Chicago)**: od pobrania danych z publicznego API,
przez architekturę medalionową w BigQuery i schemat gwiazdy, po warstwę semantyczną i dashboard w Streamlit.

| | |
|---|---|
| Źródło danych | [Divvy Trips – City of Chicago Data Portal](https://data.cityofchicago.org/Transportation/Divvy-Trips/fg6s-gzvg/about_data) |
| Projekt GCP | `bikerides-518917`, region `europe-central2` (Warszawa) |
| Ekstrakcja | Cloud Run Job (Python) → Cloud Storage |
| Hurtownia | BigQuery (bronze / silver / gold) |
| Transformacje i testy jakości | Dataform |
| Warstwa semantyczna | Dataform → dataset `semantic` (widoki i marty z nazwami biznesowymi) |
| Orkiestracja | Apache Airflow (lokalnie w Dockerze) |
| Raporty | Streamlit na Cloud Run |

Spis treści:
1. [Dane źródłowe](#1-dane-źródłowe)
2. [Architektura](#2-architektura)
3. [Jak to działa krok po kroku](#3-jak-to-działa-krok-po-kroku)
4. [Warstwy danych](#4-warstwy-danych)
5. [Schemat gwiazdy](#5-schemat-gwiazdy)
6. [Warstwa semantyczna](#6-warstwa-semantyczna)
7. [Pytania analityczne i jak na nie odpowiedzieć](#7-pytania-analityczne-i-jak-na-nie-odpowiedzieć)
8. [Jakość danych](#8-jakość-danych)
9. [Tryby ładowania](#9-tryby-ładowania)
10. [Struktura repozytorium](#10-struktura-repozytorium)
11. [Uruchomienie](#11-uruchomienie)
12. [Status realizacji](#12-status-realizacji)

---

## 1. Dane źródłowe

Zbiór **Divvy Trips** udostępniany przez City of Chicago przez API Socrata (`fg6s-gzvg`).
Dane rzeczywiste, nie generowane.

| Cecha | Wartość |
|---|---|
| Liczba przejazdów | ok. 21,2 mln |
| Zakres | 06.2013 – 12.2019 (zbiór historyczny, nieaktualizowany od 2020) |
| Stacje | 631 |
| Rowery | 6 525 |
| Ziarno | jeden wiersz = jeden przejazd |

| Kolumna źródłowa | Opis |
|---|---|
| `trip_id` | identyfikator przejazdu |
| `start_time`, `stop_time` | rozpoczęcie i zakończenie (czas lokalny Chicago) |
| `trip_duration` | czas przejazdu w sekundach wyliczony przez operatora |
| `bike_id` | identyfikator konkretnego roweru |
| `from_station_id/name`, `to_station_id/name` | stacja początkowa i końcowa |
| `from/to_latitude/longitude` | współrzędne stacji |
| `user_type` | `Subscriber` (abonent), `Customer` (klient okazjonalny), `Dependent` |
| `gender`, `birth_year` | dane demograficzne – tylko dla abonentów |

Ograniczenia źródła, które wpływają na model:
- brak **typu roweru** – modelujemy konkretny egzemplarz (`bike_id`),
- brak **identyfikatora osoby** – modelujemy profil użytkownika (typ × płeć × grupa wiekowa), nie osobę,
- brak **rzeczywistej trasy** – odległość liczymy tylko w linii prostej między stacjami.

---

## 2. Architektura

```mermaid
flowchart LR
  subgraph SRC[Źródło]
    API[API Socrata<br/>data.cityofchicago.org]
  end

  subgraph GCP[Google Cloud - bikerides-518917]
    CRJ[Cloud Run Job<br/>divvy-extract]
    GCS[(Cloud Storage<br/>bikerides-518917-landing<br/>Parquet per miesiąc)]

    subgraph BQ[BigQuery]
      BR[(bronze<br/>surowe dane)]
      SI[(silver<br/>oczyszczone + kwarantanna)]
      GO[(gold<br/>schemat gwiazdy)]
      SE[(semantic<br/>model biznesowy + marty)]
      ME[(meta<br/>audyt ETL, watermark)]
      DQ[(dq_assertions<br/>testy jakości)]
    end

    DF[Dataform<br/>repo bike-rides-dwh]
    ST[Streamlit<br/>Cloud Run]
  end

  subgraph LOCAL[Lokalnie]
    AF[Apache Airflow<br/>Docker]
  end

  GH[GitHub<br/>bike-rides-dwh]

  API -->|HTTP, strony po 50 tys.| CRJ
  CRJ -->|zapis Parquet| GCS
  GCS -->|tabela zewnętrzna + INSERT| BR
  BR --> DF
  DF --> SI --> GO --> SE
  DF -.->|asercje| DQ
  SE --> ST
  GH -->|kod modelu| DF

  AF -.->|"krok 1: uruchamia"| CRJ
  AF -.->|"krok 2: ładuje"| BR
  AF -.->|"krok 3: wywołuje workflow"| DF
  AF -.->|zapisuje| ME
  ME --> SE
```

Dlaczego tak:
- **Cloud Run Job** – płacimy tylko za czas pobierania; wiele zadań równolegle dzieli się miesiącami.
- **Cloud Storage jako landing** – surowe pliki zostają, więc każdą warstwę można odbudować bez ponownego pytania API.
- **Medalion** – każda warstwa ma jedno zadanie: bronze przechowuje, silver czyści, gold modeluje, semantic tłumaczy na język biznesu.
- **Dataform** – SQL z zależnościami, ładowaniem przyrostowym (MERGE), wbudowanymi testami i grafem zależności.
- **Airflow lokalnie** – ten sam kod DAG-ów co w Cloud Composer, bez stałego kosztu środowiska w chmurze.

---

## 3. Jak to działa krok po kroku

Jedno uruchomienie procesu ETL (np. dogranie kolejnego miesiąca):

```mermaid
sequenceDiagram
  autonumber
  participant AF as Airflow
  participant CRJ as Cloud Run Job
  participant API as API Socrata
  participant GCS as Cloud Storage
  participant BQ as BigQuery
  participant DF as Dataform

  AF->>BQ: zapis RUNNING w meta.etl_load_audit
  AF->>CRJ: uruchom (START_MONTH, END_MONTH, BATCH_ID)
  loop każdy miesiąc, strony po 50 000 wierszy
    CRJ->>API: GET ?$where=start_time w miesiącu AND trip_id > ostatni
    API-->>CRJ: JSON
  end
  CRJ->>GCS: raw/divvy_trips/year=RRRR/month=MM/trips.parquet + manifest
  AF->>BQ: sql/bronze/load_months.sql (DELETE miesiąca + INSERT z tabeli zewnętrznej)
  AF->>DF: kompilacja gałęzi main + wywołanie workflow
  DF->>BQ: silver.trips_validated (MERGE nowych rekordów)
  DF->>BQ: gold: wymiary + fact_trip (MERGE)
  DF->>BQ: semantic: przebudowa martów
  DF->>BQ: asercje jakości (dq_assertions)
  AF->>BQ: liczby rekordów, status SUCCESS/FAILED, watermark
```

1. **Ekstrakcja** (`extract/main.py`) – dla każdego miesiąca pobiera przejazdy stronami po 50 tys., sortując po `trip_id`
   (stronicowanie po kluczu, nie po offsecie). Zapisuje jeden plik Parquet na miesiąc i manifest JSON z liczbą rekordów.
   Ten sam miesiąc zawsze trafia pod tę samą ścieżkę, więc ponowne pobranie nadpisuje plik.
2. **Bronze** (`sql/bronze/load_months.sql`) – tabela zewnętrzna `bronze.ext_divvy_trips` widzi pliki z GCS;
   w jednej transakcji usuwamy ładowane miesiące z `bronze.divvy_trips_raw` i wstawiamy je od nowa z metadanymi
   (`_batch_id`, `_source_file`, `_loaded_at`).
3. **Silver** – Dataform bierze tylko rekordy z bronze nowsze niż ostatnio przetworzone (`_loaded_at`),
   typuje je, waliduje i scala (MERGE) z `silver.trips_validated`.
4. **Gold** – wymiary są przebudowywane, fakt jest ładowany przyrostowo (MERGE po `trip_id`).
5. **Semantic** – widok `przejazdy` i marty są odświeżane.
6. **Asercje** – Dataform uruchamia testy; niespełniony test oznacza błąd przebiegu.
7. **Audyt** – Airflow zapisuje wynik w `meta.etl_load_audit` i przesuwa `meta.load_watermark`.

---

## 4. Warstwy danych

| Warstwa | Dataset | Obiekty | Kto zarządza | Zawartość |
|---|---|---|---|---|
| Landing | GCS `bikerides-518917-landing` | `raw/divvy_trips/year=/month=/trips.parquet` | Cloud Run Job | pliki 1:1 z API |
| Bronze | `bronze` | `ext_divvy_trips` (zewnętrzna), `divvy_trips_raw` | Airflow (SQL) | surowe stringi + metadane ładowania |
| Silver | `silver` | `trips_validated`, `trips_clean`, `trips_rejected` | Dataform | typy, walidacja, deduplikacja, kwarantanna |
| Gold | `gold` | `fact_trip`, `dim_date`, `dim_time`, `dim_station`, `dim_bike`, `dim_rider_profile` | Dataform | schemat gwiazdy |
| Semantic | `semantic` | `przejazdy` + 10 martów | Dataform | nazwy biznesowe, miary, agregaty pod raporty |
| Meta | `meta` | `etl_load_audit`, `load_watermark` | Airflow | audyt procesów, punkt startowy przyrostu |
| Testy | `dq_assertions` | widoki asercji | Dataform | zapytania zwracające błędne wiersze |

```mermaid
flowchart LR
  B[bronze.divvy_trips_raw] --> V[silver.trips_validated<br/>incremental]
  V --> C[silver.trips_clean<br/>widok: poprawne]
  V --> R[silver.trips_rejected<br/>widok: kwarantanna]
  C --> DS[gold.dim_station]
  C --> DB[gold.dim_bike]
  C --> DR[gold.dim_rider_profile]
  DD[gold.dim_date] 
  DT[gold.dim_time]
  C --> F[gold.fact_trip<br/>incremental]
  DS & DB & DR & DD & DT --> F
  F --> P[semantic.przejazdy<br/>widok]
  P --> M[semantic: marty]
  V --> J[semantic.jakosc_danych]
  A[meta.etl_load_audit] --> E[semantic.etl_przebiegi]
```

---

## 5. Schemat gwiazdy

```mermaid
erDiagram
  fact_trip {
    INT64 trip_id PK
    DATETIME start_datetime
    DATETIME end_datetime
    DATE start_date
    INT64 start_date_key FK
    INT64 end_date_key FK
    INT64 start_time_key FK
    INT64 end_time_key FK
    INT64 start_station_key FK
    INT64 end_station_key FK
    INT64 rider_profile_key FK
    INT64 bike_key FK
    INT64 duration_seconds "miara"
    INT64 source_duration_seconds "miara"
    INT64 rider_age_at_trip "miara"
    FLOAT64 distance_km_straight "miara"
    BOOL is_round_trip
    STRING etl_batch_id
    TIMESTAMP source_loaded_at
    TIMESTAMP dw_loaded_at
  }
  dim_date {
    INT64 date_key PK "RRRRMMDD"
    DATE full_date
    INT64 year
    INT64 quarter
    INT64 month
    STRING month_name
    STRING year_month
    INT64 day_of_month
    INT64 iso_week
    INT64 day_of_week "1=pon"
    STRING day_name
    BOOL is_weekend
    STRING season
  }
  dim_time {
    INT64 time_key PK "0-23"
    STRING hour_label
    STRING part_of_day
    INT64 part_of_day_order
    BOOL is_peak_hour
  }
  dim_station {
    INT64 station_key PK
    INT64 source_station_id
    STRING station_name
    FLOAT64 latitude
    FLOAT64 longitude
    STRING station_location_status
    DATE first_seen_date
    DATE last_seen_date
    INT64 name_variants
  }
  dim_rider_profile {
    INT64 rider_profile_key PK
    STRING user_type
    STRING user_type_label
    STRING gender
    STRING gender_label
    STRING age_group
    INT64 age_group_order
    BOOL demographics_available
  }
  dim_bike {
    INT64 bike_key PK
    STRING bike_id
    DATE first_trip_date
    DATE last_trip_date
  }

  fact_trip }o--|| dim_date : "data rozpoczęcia / zakończenia"
  fact_trip }o--|| dim_time : "godzina rozpoczęcia / zakończenia"
  fact_trip }o--|| dim_station : "stacja początkowa / końcowa"
  fact_trip }o--|| dim_rider_profile : "profil użytkownika"
  fact_trip }o--|| dim_bike : "rower"
```

Decyzje projektowe:
- **Ziarno faktu**: jeden przejazd. Miary: czas przejazdu (z dat i ze źródła), wiek użytkownika, odległość w linii prostej.
- **Wymiary odgrywające role (role-playing)**: `dim_date` i `dim_time` występują jako rozpoczęcie i zakończenie,
  `dim_station` jako stacja początkowa i końcowa – fizycznie jedna tabela, dwa klucze w fakcie.
- **`dim_time` osobno od `dim_date`** – klucz daty oznacza dzień; godzina w tym samym wymiarze mieszałaby ziarna.
- **`dim_station` – SCD typu 1**: przechowujemy najnowszą nazwę i współrzędne; `name_variants` pokazuje, ile razy nazwa się zmieniała.
- **`dim_rider_profile`** – wymiar typu „junk”: kombinacje typu użytkownika, płci i grupy wiekowej (źródło nie identyfikuje osób).
- **`dim_bike`** – konkretny rower; źródło nie podaje typu roweru.
- **Klucze zastępcze** – deterministyczne hashe kluczy biznesowych (`FARM_FINGERPRINT`, `includes/keys.js`).
  Ten sam klucz biznesowy zawsze daje ten sam klucz, więc fakt nie potrzebuje wyszukiwania w wymiarach,
  a klucze są stabilne przy pełnym odświeżeniu.
- **Partycjonowanie** `fact_trip` po miesiącu daty rozpoczęcia, klastrowanie po stacjach – tańsze zapytania.

---

## 6. Warstwa semantyczna

Warstwa semantyczna oddziela raporty od technicznego modelu:
- **`semantic.przejazdy`** – widok: fakt połączony ze wszystkimi wymiarami, kolumny o nazwach biznesowych po polsku
  (`rok`, `dzien_tygodnia`, `stacja_poczatkowa`, `typ_uzytkownika`, `czas_przejazdu_min`, …).
- **Miary zdefiniowane w jednym miejscu** – `includes/measures.js`. Każdy mart używa tych samych definicji:

| Miara | Definicja |
|---|---|
| `liczba_przejazdow` | `COUNT(*)` |
| `laczny_czas_h` | suma czasu przejazdów w godzinach |
| `sredni_czas_min` | średni czas przejazdu w minutach |
| `mediana_czasu_min` | mediana czasu przejazdu (`APPROX_QUANTILES`) |
| `p90_czasu_min` | 90. percentyl czasu przejazdu |
| `sredni_dystans_km` | średnia odległość w linii prostej |
| `udzial_krotkich_proc` | % przejazdów krótszych niż 5 min |
| `udzial_dlugich_proc` | % przejazdów od 60 min |
| `udzial_okreznych_proc` | % przejazdów kończących się na stacji początkowej |
| `liczba_dni` | liczba różnych dni (do średnich dziennych) |

- **Marty** – małe tabele zagregowane pod konkretne pytania; dashboard czyta tylko je, więc nie skanuje 21 mln wierszy
  przy każdym kliknięciu.

| Mart | Ziarno | Pytania |
|---|---|---|
| `popyt_dzienny` | dzień × typ użytkownika | 1, 3, 8 |
| `popyt_godzinowy` | rok × dzień tygodnia × godzina × typ użytkownika | 2, 7, 8 |
| `stacje` | rok × typ użytkownika × stacja | 4, 6 |
| `trasy` | rok × pora dnia × typ użytkownika × para stacji | 5 |
| `czas_przejazdu` | rok × typ użytkownika × weekend × pora dnia | 7 |
| `czas_przejazdu_rozklad` | rok × typ użytkownika × weekend × przedział czasu | 7 |
| `demografia` | rok × typ × płeć × grupa wiekowa × weekend × pora dnia | 9 |
| `flota` | rok × rower | 10 |
| `jakosc_danych` | miesiąc źródłowy × problem | 11 |
| `etl_przebiegi` (widok) | przebieg ETL | 12 |

---

## 7. Pytania analityczne i jak na nie odpowiedzieć

Każde pytanie ma swój mart w `semantic` i stronę w dashboardzie. Poniżej przykładowe zapytania
(uruchamiane w BigQuery, `bq query --use_legacy_sql=false` albo w konsoli).

### A. Popyt i sezonowość

**1. Jak zmienia się liczba przejazdów w kolejnych latach i miesiącach (trend, sezonowość)?**
```sql
SELECT rok_miesiac, SUM(liczba_przejazdow) AS przejazdy
FROM semantic.popyt_dzienny
GROUP BY rok_miesiac
ORDER BY rok_miesiac;
```
Wykres: linia przejazdów miesięcznie; słupki wg `sezon`.

**2. W jakich godzinach i dniach tygodnia popyt jest największy? Czy w dni robocze widać szczyty?**
```sql
SELECT czy_weekend, godzina_rozpoczecia,
       ROUND(SUM(liczba_przejazdow) / SUM(liczba_dni), 1) AS srednio_przejazdow_dziennie
FROM semantic.popyt_godzinowy
GROUP BY ALL
ORDER BY czy_weekend, godzina_rozpoczecia;
```
Wykres: dwie linie (dni robocze / weekend) – szczyty ok. 8:00 i 17:00 w dni robocze; mapa ciepła dzień tygodnia × godzina.

**3. Czym różnią się weekendy od dni roboczych (liczba i długość przejazdów)?**
```sql
SELECT czy_weekend,
       ROUND(SUM(liczba_przejazdow) / COUNT(DISTINCT data_rozpoczecia), 0) AS przejazdy_dziennie,
       ROUND(SUM(laczny_czas_h) * 60 / SUM(liczba_przejazdow), 1) AS sredni_czas_min
FROM semantic.popyt_dzienny
GROUP BY czy_weekend;
```

### B. Stacje i trasy

**4. Które stacje są najpopularniejsze jako początek i koniec przejazdu?**
```sql
SELECT stacja, szerokosc, dlugosc,
       SUM(liczba_rozpoczec) AS rozpoczecia, SUM(liczba_zakonczen) AS zakonczenia
FROM semantic.stacje
GROUP BY ALL
ORDER BY rozpoczecia DESC
LIMIT 10;
```
Wykres: ranking słupkowy + mapa stacji (wielkość punktu = liczba przejazdów).

**5. Jakie trasy są najczęstsze i czy zależą od pory dnia?**
```sql
SELECT pora_dnia, trasa, SUM(liczba_przejazdow) AS przejazdy
FROM semantic.trasy
WHERE NOT czy_przejazd_okrezny
GROUP BY ALL
QUALIFY ROW_NUMBER() OVER (PARTITION BY pora_dnia ORDER BY przejazdy DESC) <= 5
ORDER BY pora_dnia, przejazdy DESC;
```
Wykres: top tras per pora dnia; linie tras na mapie.

**6. Które stacje mają największą nierównowagę startów i zakończeń (problem relokacji rowerów)?**
```sql
SELECT stacja, SUM(saldo_rowerow) AS saldo,
       SUM(liczba_rozpoczec) AS rozpoczecia, SUM(liczba_zakonczen) AS zakonczenia
FROM semantic.stacje
WHERE rok = 2019
GROUP BY stacja
ORDER BY ABS(SUM(saldo_rowerow)) DESC
LIMIT 15;
```
Saldo > 0 – rowery się gromadzą; saldo < 0 – stacja się opróżnia i wymaga dowożenia rowerów.

### C. Czas przejazdów

**7. Jaki jest średni i medianowy czas przejazdu i jak zależy od pory dnia?**
```sql
SELECT pora_dnia, typ_uzytkownika, liczba_przejazdow, sredni_czas_min, mediana_czasu_min, p90_czasu_min,
       udzial_krotkich_proc, udzial_dlugich_proc
FROM semantic.czas_przejazdu
WHERE rok = 2019 AND NOT czy_weekend
ORDER BY pora_dnia_kolejnosc, typ_uzytkownika;
```
Rozkład (histogram): `semantic.czas_przejazdu_rozklad` po `przedzial_czasu_kolejnosc`.
Średnia jest wyraźnie wyższa od mediany – kilka bardzo długich przejazdów ciągnie średnią w górę.

### D. Segmenty użytkowników

**8. Czym różni się korzystanie z rowerów przez abonentów i klientów okazjonalnych?**
```sql
SELECT typ_uzytkownika, czy_weekend,
       SUM(liczba_przejazdow) AS przejazdy,
       ROUND(SUM(laczny_czas_h) * 60 / SUM(liczba_przejazdow), 1) AS sredni_czas_min
FROM semantic.popyt_dzienny
GROUP BY ALL
ORDER BY typ_uzytkownika, czy_weekend;
```
Profil godzinowy per typ: `semantic.popyt_godzinowy` (abonenci – szczyty dojazdów do pracy, klienci okazjonalni – popołudnia i weekendy).

**9. Jak sposób korzystania zależy od wieku i płci abonentów?**
```sql
SELECT grupa_wiekowa, plec,
       SUM(liczba_przejazdow) AS przejazdy,
       ROUND(SUM(sredni_czas_min * liczba_przejazdow) / SUM(liczba_przejazdow), 1) AS sredni_czas_min
FROM semantic.demografia
WHERE czy_dane_demograficzne
GROUP BY ALL
ORDER BY ANY_VALUE(grupa_wiekowa_kolejnosc), plec;
```
Uwaga: dane demograficzne mają tylko abonenci; klienci okazjonalni są w grupie „Brak danych”.

**10. Jak intensywnie wykorzystywana jest flota?**
```sql
SELECT rok,
       COUNT(*) AS aktywne_rowery,
       ROUND(AVG(liczba_przejazdow), 0) AS srednio_przejazdow_na_rower,
       ROUND(AVG(laczny_czas_h), 1) AS srednio_godzin_jazdy_na_rower,
       APPROX_QUANTILES(liczba_przejazdow, 100)[OFFSET(50)] AS mediana_przejazdow_na_rower
FROM semantic.flota
GROUP BY rok
ORDER BY rok;
```
Wykres: liczba aktywnych rowerów w latach + histogram przejazdów na rower.

### E. Jakość danych i ETL

**11. Jaka jest jakość danych (odrzucenia, duplikaty, braki, anomalie)?**
```sql
SELECT rok, typ_problemu, problem, SUM(liczba_rekordow) AS rekordy,
       ROUND(100 * SUM(liczba_rekordow) / SUM(liczba_rekordow_miesiaca), 3) AS udzial_proc
FROM semantic.jakosc_danych
WHERE typ_problemu != 'Poprawny'
GROUP BY ALL
ORDER BY rok, rekordy DESC;
```
Szczegóły pojedynczych rekordów: `silver.trips_rejected` (kolumny `reject_reason`, `reject_reason_label`).

**12. Czy procesy ETL przebiegają poprawnie?**
```sql
SELECT id_ladowania, tryb_ladowania, miesiac_od, miesiac_do, czas_trwania_min,
       rekordy_ze_zrodla, rekordy_wstawione, rekordy_zaktualizowane, rekordy_odrzucone, status, blad
FROM semantic.etl_przebiegi
ORDER BY rozpoczecie DESC;
```

### Mapa: pytanie → tabele

| # | Pytanie | Mart semantyczny | Tabele gwiazdy |
|---|---|---|---|
| 1 | Trend i sezonowość | `popyt_dzienny` | `fact_trip`, `dim_date` |
| 2 | Godziny i dni tygodnia | `popyt_godzinowy` | `fact_trip`, `dim_date`, `dim_time` |
| 3 | Weekend vs dzień roboczy | `popyt_dzienny` | `fact_trip`, `dim_date` |
| 4 | Najpopularniejsze stacje | `stacje` | `fact_trip`, `dim_station` (2 role) |
| 5 | Najczęstsze trasy | `trasy` | `fact_trip`, `dim_station` (2 role), `dim_time` |
| 6 | Nierównowaga stacji | `stacje` | `fact_trip`, `dim_station` |
| 7 | Czas przejazdu | `czas_przejazdu`, `czas_przejazdu_rozklad` | `fact_trip`, `dim_time` |
| 8 | Abonenci vs okazjonalni | `popyt_dzienny`, `popyt_godzinowy` | `fact_trip`, `dim_rider_profile` |
| 9 | Wiek i płeć | `demografia` | `fact_trip`, `dim_rider_profile` |
| 10 | Wykorzystanie floty | `flota` | `fact_trip`, `dim_bike` |
| 11 | Jakość danych | `jakosc_danych` | `silver.trips_validated` |
| 12 | Przebiegi ETL | `etl_przebiegi` | `meta.etl_load_audit` |

---

## 8. Jakość danych

### Reguły walidacji w silver

| Kod | Typ | Reguła |
|---|---|---|
| `MISSING_TRIP_ID` | odrzucenie | brak lub nienumeryczny `trip_id` |
| `DUPLICATE_TRIP_ID` | odrzucenie | ten sam `trip_id` więcej niż raz |
| `MISSING_TIMESTAMP` | odrzucenie | brak lub nieparsowalna data rozpoczęcia/zakończenia |
| `MISSING_STATION` | odrzucenie | brak stacji początkowej lub końcowej |
| `MISSING_BIKE` | odrzucenie | brak `bike_id` |
| `MISSING_USER_TYPE` | odrzucenie | brak typu użytkownika |
| `END_BEFORE_START` | odrzucenie | zakończenie przed rozpoczęciem |
| `DURATION_OVER_24H` | odrzucenie | przejazd dłuższy niż 24 h (np. zgubiony rower) |
| `is_birth_year_invalid` | ostrzeżenie | wiek poza 16–90 lat – rok urodzenia zerowany, rekord zostaje |
| `is_duration_mismatch` | ostrzeżenie | czas z dat różni się od `trip_duration` o ponad 2 min |
| `is_missing_coordinates` | ostrzeżenie | brak współrzędnych stacji |

Odrzucone rekordy nie znikają – trafiają do kwarantanny `silver.trips_rejected` z powodem odrzucenia.
Progi i etykiety są w `includes/rules.js`.

### Asercje Dataform

Asercja to zapytanie zwracające błędne wiersze; jeśli zwróci cokolwiek, przebieg kończy się błędem.

| Rodzaj | Gdzie | Co sprawdza |
|---|---|---|
| `uniqueKey` | każda tabela | unikalność klucza (`trip_id`, `station_key`, …) |
| `nonNull` | każda tabela | brak pustych kluczy i wymaganych pól |
| `rowConditions` | silver, fakt | np. czas przejazdu 0–24 h, koniec ≥ początek, wiek 16–90 |
| `fact_trip_referential_integrity` | gold | każdy klucz obcy faktu istnieje w wymiarze |
| `reconciliation_bronze_silver` | silver | żaden rekord nie ginie: bronze = poprawne + odrzucone (per miesiąc) |
| `reconciliation_silver_gold` | gold | wszystkie poprawne przejazdy są w fakcie (per miesiąc) |
| `reconciliation_gold_semantic` | semantic | marty sumują się do liczby przejazdów w fakcie |

---

## 9. Tryby ładowania

| Tryb | DAG Airflow | Działanie |
|---|---|---|
| Wsad inicjalny | `divvy_initial_load` | pobranie 06.2013–06.2019 (wiele zadań Cloud Run równolegle) → bronze → pełny workflow Dataform |
| Przyrostowy | `divvy_incremental` | kolejny miesiąc po `meta.load_watermark` (lub wskazany) → bronze → Dataform w trybie przyrostowym |
| Pełne odświeżenie | `divvy_full_refresh` | przebudowa silver/gold/semantic od zera z bronze; opcjonalnie ponowna ekstrakcja ze źródła |

Ładowanie jest **idempotentne**: ponowne wgranie miesiąca nadpisuje plik w GCS, zastępuje miesiąc w bronze,
a w silver i gold rekordy są aktualizowane przez MERGE (`uniqueKey`), nie dublowane.

### DAG-i

```mermaid
flowchart LR
  subgraph I[divvy_initial_load - ręcznie]
    i0[bootstrap_tables] --> i1[plan] --> i2[audit_start] --> i3[extract<br/>Cloud Run, N zadań] --> i4[load_bronze] --> i5[dataform_compile] --> i6[dataform_run<br/>full refresh] --> i7[audit_finish]
  end
  subgraph N[divvy_incremental - codziennie 6:00]
    n0[resolve_month<br/>short circuit] --> n1[plan] --> n2[audit_start] --> n3[extract] --> n4[load_bronze] --> n5[dataform_compile] --> n6[dataform_run<br/>przyrostowo] --> n7[audit_finish]
  end
  subgraph F[divvy_full_refresh - ręcznie]
    f1[plan] --> f2[audit_start] --> f3{choose_path}
    f3 -->|reextract| f4[extract] --> f5[load_bronze] --> f6[dataform_compile]
    f3 -->|bez ekstrakcji| f7[use_existing_bronze] --> f6
    f6 --> f8[dataform_run<br/>full refresh] --> f9[audit_finish]
  end
```

| Zadanie | Operator | Co robi |
|---|---|---|
| `bootstrap_tables` | `BigQueryInsertJobOperator` | `sql/bootstrap.sql` – tworzy tabele bronze i meta, jeśli ich nie ma |
| `resolve_month` | `@task.short_circuit` | miesiąc po watermarku (lub parametr `month`); sprawdza w API, czy są dane – jeśli nie, pomija resztę runu |
| `plan` | `@task` | zakres miesięcy, `batch_id`, parametry dla Cloud Run Job |
| `audit_start` | `@task` | wiersz `RUNNING` w `meta.etl_load_audit` + liczba wierszy faktu przed ładowaniem |
| `extract` | `CloudRunExecuteJobOperator` | uruchamia `divvy-extract` z `START_MONTH`, `END_MONTH`, `BATCH_ID`, liczbą zadań |
| `load_bronze` | `BigQueryInsertJobOperator` | `sql/bronze/load_months.sql` dla zakresu z planu |
| `dataform_compile` | `DataformCreateCompilationResultOperator` | kompiluje model z gałęzi `main` repozytorium GitHub |
| `dataform_run` | `DataformCreateWorkflowInvocationOperator` | uruchamia workflow (przyrostowo lub full refresh) i czeka na wynik asercji |
| `audit_finish` | `@task` | liczby rekordów (źródło z manifestów, bronze, wstawione, zaktualizowane, odrzucone, duplikaty), `SUCCESS`, przesunięcie watermarku |

Błąd dowolnego zadania (po ponowieniu) oznacza przebieg w audycie jako `FAILED` z komunikatem błędu (`on_failure_callback`).

Airflow działa lokalnie w Dockerze i łączy się z GCP Twoimi poświadczeniami `gcloud`, podszywając się
(impersonation) pod konto `sa-airflow` – bez kluczy kont serwisowych.

### Wynik wsadu inicjalnego (06.2013–06.2019)

| Miara | Wartość |
|---|---|
| Rekordy ze źródła (manifesty) | 18 897 968 |
| Rekordy w bronze | 18 897 968 |
| Przejazdy w `fact_trip` | 18 895 911 |
| Odrzucone (kwarantanna) | 2 057 – w tym 2 039 przejazdów > 24 h i 18 z końcem przed początkiem |
| Czas całego runu | 7 min (8 równoległych zadań Cloud Run) |

### Scenariusz pokazu na żywo

Po wsadzie inicjalnym okres 07–12.2019 nie jest załadowany (watermark = 2019-06).

1. Pokaż dashboard / `semantic.etl_przebiegi` – dane kończą się na czerwcu 2019.
2. W Airflow (http://localhost:8080) uruchom `divvy_incremental` (Trigger) – bez parametrów sam wybierze 2019-07.
3. Pokaż w widoku Graph kolejne zadania: ekstrakcja w Cloud Run, bronze, Dataform, audyt (ok. 2–3 min).
4. Pokaż nowy wiersz w `semantic.etl_przebiegi` (rekordy ze źródła = bronze = wstawione) i lipiec 2019 w dashboardzie.
5. Opcjonalnie: `divvy_full_refresh` – przebudowa całej hurtowni z bronze w kilka minut, liczby się nie zmieniają.

`divvy_incremental` ma harmonogram codziennie o 6:00, ale jest wstrzymany (paused) – włącz go tylko,
jeśli chcesz, żeby sam dogrywał kolejne miesiące.

---

## 10. Struktura repozytorium

```
bike-rides-dwh/
├── extract/                     # Cloud Run Job: API → GCS
│   ├── main.py
│   ├── Dockerfile
│   └── requirements.txt
├── sql/
│   ├── bootstrap.sql            # tabele bronze i meta (poza Dataform)
│   └── bronze/load_months.sql   # GCS → bronze dla zakresu miesięcy
├── workflow_settings.yaml       # konfiguracja Dataform
├── includes/                    # wspólny kod Dataform
│   ├── keys.js                  # klucze zastępcze
│   ├── rules.js                 # reguły biznesowe i jakości
│   └── measures.js              # definicje miar
├── definitions/                 # model Dataform
│   ├── sources/                 # deklaracje tabel zewnętrznych dla Dataform
│   ├── silver/
│   ├── gold/
│   ├── semantic/
│   └── assertions/
├── infra/                       # skrypty GCP (PowerShell)
│   ├── config.ps1
│   ├── setup.ps1                # API, bucket, datasety, konta serwisowe, IAM
│   ├── deploy_extract.ps1       # build + deploy Cloud Run Job
│   ├── setup_dataform.ps1       # repozytorium Dataform podpięte pod GitHub
│   └── dataform_local.ps1       # Dataform CLI w Dockerze
├── airflow/
│   ├── docker-compose.yaml      # lokalny Airflow 3 + Postgres
│   └── watch_run.ps1            # podgląd stanu ostatniego runu w terminalu
├── dags/                        # DAG-i Airflow
│   ├── divvy_common.py          # konfiguracja, wspólne zadania i operatory
│   ├── divvy_initial_load.py
│   ├── divvy_incremental.py
│   └── divvy_full_refresh.py
├── dashboard/                   # (etap 4) aplikacja Streamlit
└── docs/PLAN.md                 # plan projektu
```

Pliki Dataform leżą w katalogu głównym, bo Dataform w GCP wymaga `workflow_settings.yaml` w korzeniu repozytorium.

---

## 11. Uruchomienie

Wymagania: Google Cloud SDK (`gcloud`, `bq`), Docker Desktop, Python 3.10+, dostęp do projektu `bikerides-518917`.

```powershell
# logowanie (raz)
gcloud auth login
gcloud auth application-default login

# 1. infrastruktura (raz, bezpieczne do ponownego uruchomienia)
.\infra\setup.ps1
.\infra\deploy_extract.ps1
Get-Content sql\bootstrap.sql -Raw | bq --project_id bikerides-518917 query --use_legacy_sql=false --location europe-central2
.\infra\setup_dataform.ps1          # pyta o token GitHub (Contents: Read and write)

# 2. Airflow (UI: http://localhost:8080, bez logowania)
docker compose -f airflow/docker-compose.yaml up -d
#    w UI: włącz i uruchom divvy_initial_load (parametry: month_from, month_to, parallel_tasks)
.\airflow\watch_run.ps1 divvy_initial_load        # podgląd postępu w terminalu
docker compose -f airflow/docker-compose.yaml down  # zatrzymanie
```

Zmiany w modelu Dataform trzeba wypchnąć na GitHub (`main`) – Airflow kompiluje model z repozytorium.

Ręczne wykonanie tych samych kroków bez Airflow:

```powershell
# ekstrakcja zakresu miesięcy (4 zadania równolegle)
gcloud run jobs execute divvy-extract --region europe-central2 --project bikerides-518917 `
  --update-env-vars "START_MONTH=2019-01,END_MONTH=2019-06,BATCH_ID=manual_2019h1" --tasks 4 --wait

# GCS → bronze
Get-Content sql\bronze\load_months.sql -Raw | bq --project_id bikerides-518917 query --use_legacy_sql=false `
  --location europe-central2 --parameter "month_from:DATE:2019-01-01" --parameter "month_to:DATE:2019-06-01"

# transformacje Dataform (lokalnie, przez Docker)
.\infra\dataform_local.ps1 compile
.\infra\dataform_local.ps1 run                    # przyrostowo
.\infra\dataform_local.ps1 run --full-refresh     # od zera
```

Koszty: brak stałych opłat (bez Cloud Composera); ekstrakcja i BigQuery mieszczą się praktycznie w darmowych limitach.
Na projekcie ustawiony jest budżet 80 zł z alertami 50/90/100%.

---

## 12. Status realizacji

| Etap | Status |
|---|---|
| 1. Infrastruktura GCP + Cloud Run Job ekstrakcji | ✅ gotowe |
| 2. Dataform: silver, gold, semantic, asercje | ✅ gotowe |
| 3. Airflow: 3 DAG-i, wsad inicjalny 06.2013–06.2019 | ✅ gotowe |
| 4. Dashboard Streamlit na Cloud Run | ⏳ planowane |
| 5. Dokumentacja i próba prezentacji | ⏳ planowane |
