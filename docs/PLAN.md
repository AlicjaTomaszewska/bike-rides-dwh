# Divvy Bike Rides – plan projektu hurtowni danych

## Źródło danych
[Divvy Trips – City of Chicago](https://data.cityofchicago.org/Transportation/Divvy-Trips/fg6s-gzvg/about_data), API Socrata (`fg6s-gzvg`).
21,2 mln przejazdów, 06.2013–12.2019, zbiór historyczny (nieaktualizowany od 2020).
Kolumny: `trip_id, start_time, stop_time, bike_id, trip_duration, from/to_station_id, from/to_station_name,
from/to_latitude/longitude, user_type (Subscriber/Customer), gender, birth_year`.
Brak typu roweru; dane demograficzne tylko dla subskrybentów (~23% braków).

## Architektura (GCP `bikerides-518917`, region `europe-central2`)
| Element | Technologia |
|---|---|
| Ekstrakcja | Cloud Run Job `divvy-extract` (Python) → GCS `raw/divvy_trips/year=/month=/trips.parquet` |
| Bronze | BigQuery `bronze` – surowe dane 1:1 + metadane ładowania |
| Silver | Dataform → `silver` – typowanie, deduplikacja, walidacje, `trips_rejected` |
| Gold | Dataform → `gold` – schemat gwiazdy + `etl_load_audit` |
| Warstwa semantyczna | Dataform → `semantic` – widoki z miarami i nazwami biznesowymi |
| Orkiestracja | Apache Airflow lokalnie (Docker) |
| Raporty | Streamlit na Cloud Run |

## Schemat gwiazdy (gold)
- `fact_trip` – jeden wiersz na przejazd: `trip_id, start_date_key, end_date_key, start_time_key, end_time_key,
  start_station_key, end_station_key, rider_profile_key, bike_key, duration_seconds, source_duration_seconds,
  rider_age_at_trip, distance_km_straight, is_round_trip, etl_batch_id, source_loaded_at, dw_loaded_at`
- `dim_date` (role: data startu i końca), `dim_time` (godzina, pora dnia, szczyt), `dim_station` (SCD1),
  `dim_rider_profile` (user_type × gender × age_group), `dim_bike` (bike_id)
- Klucze zastępcze to deterministyczne hashe (`FARM_FINGERPRINT`) kluczy biznesowych – stabilne przy full refresh.
- `meta.etl_load_audit` i `meta.load_watermark` – tabele techniczne zapisywane przez Airflow.

## Silver – reguły walidacji
Odrzucenie (kwarantanna `silver.trips_rejected`): brak trip_id, duplikat trip_id, brak/błędna data, brak stacji,
brak roweru, brak typu użytkownika, zakończenie przed rozpoczęciem, czas > 24 h.
Ostrzeżenie (rekord zostaje): rok urodzenia poza wiekiem 16–90 (wyzerowany), czas z dat ≠ czas ze źródła (> 2 min),
brak współrzędnych.

## Warstwa semantyczna (`semantic`)
Widok `przejazdy` (fakt + wszystkie wymiary, nazwy biznesowe) oraz marty: `popyt_dzienny` (P1, P3, P8),
`popyt_godzinowy` (P2, P7, P8), `stacje` (P4, P6), `trasy` (P5), `czas_przejazdu` i `czas_przejazdu_rozklad` (P7),
`demografia` (P9), `flota` (P10), `jakosc_danych` (P11), `etl_przebiegi` (P12).
Miary zdefiniowane raz w `includes/measures.js`.

## Asercje Dataform
Wbudowane (unikalność, nie-null, warunki wierszy) na każdej tabeli oraz własne: integralność referencyjna faktu,
uzgodnienie liczby rekordów bronze → silver → gold → semantic.

## Pytania biznesowe
1. Trend i sezonowość liczby przejazdów (lata, miesiące).
2. Popyt wg godzin i dni tygodnia; szczyty w dni robocze.
3. Weekend vs dzień roboczy – liczba i długość przejazdów.
4. Najpopularniejsze stacje startowe i końcowe (mapa).
5. Najczęstsze trasy (pary stacji) i ich zależność od pory dnia.
6. Stacje z największą nierównowagą startów i zakończeń.
7. Średni i medianowy czas przejazdu wg pory dnia.
8. Subskrybenci vs klienci okazjonalni – różnice w zachowaniu.
9. Wpływ wieku i płci subskrybentów na korzystanie z rowerów.
10. Wykorzystanie floty – przejazdy i czas jazdy na rower.
11. Jakość danych – odrzucone rekordy, duplikaty, braki, anomalie.
12. Poprawność procesów ETL – liczby rekordów, czasy, statusy.

## Tryby ładowania (DAG-i Airflow)
| Tryb | DAG | Działanie |
|---|---|---|
| Wsad inicjalny | `divvy_initial_load` | 06.2013–06.2019 równolegle → bronze → pełny workflow Dataform |
| Przyrostowy | `divvy_incremental` | kolejny miesiąc po `meta.load_watermark` (lub podany) → bronze → Dataform incremental |
| Full refresh | `divvy_full_refresh` | przebudowa silver/gold/semantic z bronze; opcjonalnie ponowna ekstrakcja (`reextract=true`) |

Demo na żywo: 07–12.2019 zostaje niezaładowane i jest dogrywane przyrostowo podczas prezentacji.

## Etapy
1. Infrastruktura GCP + Cloud Run Job ekstrakcji
2. Dataform: silver → gold → semantic + assertions
3. Airflow lokalnie: 3 DAG-i, wsad inicjalny
4. Dashboard Streamlit (5 stron) na Cloud Run
5. Dokumentacja i próba prezentacji
