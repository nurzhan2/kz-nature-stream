# kz-nature-stream

SIS 2, Data Collection & Preparation (KBTU).
**Data streaming and validation pipeline with Apache Kafka and Pandera.**

Topic: wildlife and plant observations in **Kazakhstan** from the citizen-science
platform [iNaturalist](https://www.inaturalist.org). We take 2025 observations
(100 per month, 1200 total), send them through Kafka, validate with Pandera,
clean with pandas/NumPy, store in SQLite and look at what people observe
in Kazakhstan, when and where.

Research questions:
1. In which months is iNaturalist most active in Kazakhstan?
2. Which groups (plants, birds, insects ...) dominate in each season?
3. Which groups get "research grade" (confirmed ID) more often?
4. Where are the observations - is it all around Almaty?

## Pipeline

```
iNaturalist API ──> api_client.py ──> data/raw_data.csv
                                           │
                                     producer.py  (JSON, key=obs_id, + 6 broken test rows)
                                           │
                              Kafka topic kz-inat-observations (3 partitions)
                                           │
                                     consumer.py  (stops on end-of-stream marker from every partition)
                                           │
                                     validator.py (Pandera)  ──> invalid_records.csv
                                           │
                                     cleaner.py  (pandas + NumPy)  ──> processed.csv
                                           │
                                     loader.py   (SQLite, INSERT OR IGNORE)  ──> output.db
                                           │
                                     analysis.py (EDA)  ──> figures/*.png
```

## Structure

```
main.py              runs everything in order
docker-compose.yml   kafka broker (KRaft, no zookeeper)
requirements.txt
src/
  config.py          settings (env vars, see .env.example)
  api_client.py      API requests, retries, flatten json -> csv
  producer.py        topic creation + kafka producer
  consumer.py        kafka consumer
  validator.py       pandera schema
  cleaner.py         cleaning, numpy features, groupby, pivot/melt
  loader.py          sqlite schema, load, verification queries
  analysis.py        eda + 4 figures
  stats.py           small json file with counts of every stage
data/                raw_data.csv, output.db, logs, csv results
figures/             plots
docs/data_dictionary.md
report/project_report.pdf
```

## Requirements

- Python 3.11+ (tested on 3.12 and 3.13)
- Docker Desktop (for Kafka) **or** Java 17+ and the Kafka 3.9 binary
- internet (iNaturalist API, no key needed)

## Setup

```bash
git clone https://github.com/nurzhan2/kz-nature-stream.git
cd kz-nature-stream
python -m venv .venv
# windows: .venv\Scripts\activate    linux/mac: source .venv/bin/activate
pip install -r requirements.txt
```

### Start Kafka

Option A - Docker:

```bash
docker compose up -d
docker compose ps          # wait for "healthy"
```

Option B - without Docker (what we used on Windows), Kafka 3.9.1 in KRaft mode:

```bat
curl -L -o kafka.tgz https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz
tar -xzf kafka.tgz && cd kafka_2.13-3.9.1
:: in config\kraft\server.properties set  log.dirs=C:/kafka/data
for /f %i in ('bin\windows\kafka-storage.bat random-uuid') do set KID=%i
bin\windows\kafka-storage.bat format -t %KID% -c config\kraft\server.properties
bin\windows\kafka-server-start.bat config\kraft\server.properties
```

(on linux/mac the same with `bin/*.sh`).

Windows 11 note: new Windows has no `wmic`, and `kafka-server-start.bat` calls it
to pick the heap size. Set the heap yourself before starting, then it is skipped:
`set KAFKA_HEAP_OPTS=-Xmx1G -Xms1G`.

Broker address is `localhost:9092`. To use another one: `set KAFKA_BOOTSTRAP=host:port`.

### Topic

The producer creates the topic itself if it does not exist:
`kz-inat-observations`, 3 partitions, replication factor 1, retention 7 days.
Manual way:

```bash
docker exec sis2-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic kz-inat-observations --partitions 3 --replication-factor 1
docker exec sis2-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic kz-inat-observations
```

### API config

No API key. Parameters (env vars, defaults in `.env.example`):
`INAT_PLACE_ID=7342` (Kazakhstan), `INAT_YEAR=2025`, `INAT_PER_MONTH=100`.

## Run

Whole pipeline:

```bash
python main.py                 # collect from API + everything else
python main.py --skip-collect  # reuse data/raw_data.csv (no API calls)
```

Step by step (same order as main.py):

```bash
python -m src.api_client                        # 1. collect -> data/raw_data.csv
python -m src.consumer --run-id demo            # 2. terminal 1: consumer waits
python -m src.producer --run-id demo            # 3. terminal 2: producer sends
python -m src.validator                         # 4. pandera
python -m src.cleaner                           # 5. cleaning
python -m src.loader                            # 6. load 2 times + SQL checks
python -m src.analysis                          # 7. EDA + figures
```

Consumer and producer must use the same `--run-id`. The consumer stops by
itself when it gets the end-of-stream marker from all partitions.

## Expected output

- `data/raw_data.csv` - 1200 rows from the API
- `data/consumed.jsonl` - 1206 messages (1200 + 6 test rows)
- `data/invalid_records.csv` - the 6 test rows (+ real bad rows if any) with reasons
- `data/processed.csv`, `data/output.db`
- `figures/01..04_*.png`
- the last block of `main.py` prints counts for every stage. Our run (25.11.2026):

```
                stage  count
   collected from API   1200
   test records added      6
   published to Kafka   1206
  consumed from Kafka   1206
      valid (pandera)   1200
    invalid (pandera)      6
  - of them test rows      6
  - of them real rows      0
       after cleaning   1137
 inserted on 1st load   1137
 inserted on 2nd load      0   <- idempotency
       rows in SQLite   1137
```

1200 -> 1137 after cleaning: 8 rows were the same sighting uploaded twice,
55 were captive/cultivated or had a GPS error over 50 km.
The API data changes over time, so a fresh `python main.py` can give slightly
different numbers; `--skip-collect` repeats exactly our run from `data/raw_data.csv`.

## Check that it worked

```bash
sqlite3 data/output.db "SELECT COUNT(*), COUNT(DISTINCT obs_id) FROM observations;"
sqlite3 data/output.db "SELECT * FROM load_log;"
```

or `python -m src.loader` - it loads again (inserts 0) and prints the checks.
Full console output of the last run is in `data/pipeline_log.txt`.

## Group

See the report (`report/project_report.pdf`), section 12.
