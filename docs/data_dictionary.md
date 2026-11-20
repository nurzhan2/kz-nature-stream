# Data dictionary

Source: iNaturalist API v1, `GET https://api.inaturalist.org/v1/observations`
(place_id=7342 Kazakhstan, year=2025, one request per month, 100 records each).

## Raw / Kafka message fields (`data/raw_data.csv`, topic `kz-inat-observations`)

| field | type | example | meaning |
|---|---|---|---|
| obs_id | int | 260512345 | iNaturalist observation id (unique) |
| observed_on | date | 2025-05-14 | local date when the organism was seen |
| time_observed_at | datetime (tz) | 2025-05-14T10:21:00+05:00 | exact time, often empty |
| created_at | datetime (tz) | 2025-05-15T08:02:11+05:00 | when it was uploaded |
| quality_grade | category | research / needs_id / casual | community quality status |
| iconic_taxon | category | Aves, Plantae, Insecta ... | big group of the organism |
| taxon_id | int | 43199 | id of the identified taxon |
| taxon_name | text | Ochotona rutila | scientific name |
| taxon_rank | category | species, genus ... | level of identification |
| common_name | text | Turkestan Red Pika | English name |
| threatened | bool | False | taxon is threatened (IUCN/national lists) |
| introduced | bool | False | taxon is introduced (not native) |
| latitude | float | 43.0579 | WGS84 latitude |
| longitude | float | 76.9725 | WGS84 longitude |
| positional_accuracy | float, m | 25 | GPS error radius in meters, can be empty |
| obscured | bool | False | location is blurred for privacy/protection |
| place_guess | text | Medeu District, Almaty, Kazakhstan | free text place name |
| user_login | text | stephenmanktelow | observer |
| user_obs_count | int | 1763 | total observations of this observer |
| identifications_count | int | 3 | number of IDs from people |
| num_agreements | int | 2 | IDs that agree with the community taxon |
| num_disagreements | int | 0 | IDs that disagree |
| faves_count | int | 1 | likes |
| comments_count | int | 0 | comments |
| photos_count | int | 2 | number of photos |
| captive | bool | False | captive/cultivated (zoo, garden) |
| license_code | category | cc-by-nc | license of the record |
| is_test | bool | False | added by producer, True only for broken test rows |
| run_id | text | 20261125-190102 | pipeline run that sent the message |

## Columns added in cleaning (`data/processed.csv`)

| field | type | meaning |
|---|---|---|
| has_accuracy | bool | positional_accuracy is known |
| region | text | last part of place_guess, lowercase |
| dist_almaty_km | float | haversine distance to Almaty center (NumPy) |
| agreement_ratio | float | num_agreements / identifications_count, 0 when no IDs |
| log_user_obs | float | log1p(user_obs_count) |
| upload_delay_days | int | days between observed_on and created_at |
| month | int | 1..12 |
| season | text | winter / spring / summer / autumn |

## SQLite (`data/output.db`)

- `taxa(taxon_id PK, name, rank, common_name, iconic_taxon, threatened, introduced)`
- `observations(obs_id PK, taxon_id FK -> taxa, observed_on, created_at, month, season, quality_grade, iconic_taxon, latitude, longitude, positional_accuracy, dist_almaty_km, place_guess, region, user_login, identifications_count, num_agreements, agreement_ratio, faves_count, comments_count, photos_count, upload_delay_days)`
- `load_log(run_at, processed, inserted, total_after)` - one row per load, used for the idempotency check

## Other files

- `data/month_totals.csv` - how many observations the API has for each month (whole Kazakhstan, not only our sample)
- `data/invalid_records.csv` - rows rejected by pandera + reason
- `data/validated.csv` - rows that passed pandera
- `data/group_summary.csv`, `data/month_by_group_pivot.csv` - groupby / pivot results
- `data/pipeline_log.txt` - full console output of the last `python main.py`
