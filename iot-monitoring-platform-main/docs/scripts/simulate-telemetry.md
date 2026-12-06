# Industrial Conveyor Telemetry Simulator

## What it does

`scripts/simulate_telemetry.py` simulates IoT sensors installed on industrial conveyor systems in mining sites.

It generates electric motor temperature and electrical cabinet humidity readings for conveyors such as `convoyeur-01`.

## Simulation scenarios

- `normal`: motor temperature between 40 and 60 C and humidity between 30 and 60%.
- `motor_overheat`: gradually increases the first conveyor motor temperature up to 100 C.
- `excessive_humidity`: gradually increases humidity inside the first conveyor electrical cabinet up to 100%.

Other conveyors continue generating normal readings during anomaly scenarios.

## Data format

Each telemetry message keeps the existing API-compatible fields:

- `device_id`: conveyor identifier.
- `temperature`: motor temperature in Celsius.
- `humidity`: electrical cabinet humidity in percent.
- `recorded_at`: UTC timestamp.

## Important functions

- `parse_args()`: reads simulation arguments.
- `normal_reading()`: generates normal readings.
- `motor_overheat_reading()`: simulates motor overheating.
- `excessive_humidity_reading()`: simulates excessive humidity.
- `simulate()`: sends telemetry to the ingestion API.

## Dependencies

The script depends on HTTPX and `shared/config.py`.

The ingestion endpoint is read from `INGESTION_URL`.

## How to run it

### Normal simulation

```powershell
docker compose --profile tools run --rm simulator --devices 3 --interval 1 --count 5 --scenario normal
```

### Motor overheating

```powershell
docker compose --profile tools run --rm simulator --devices 3 --interval 1 --count 36 --scenario motor_overheat
```

### Excessive cabinet humidity

```powershell
docker compose --profile tools run --rm simulator --devices 3 --interval 1 --count 36 --scenario excessive_humidity
```

### Direct Python execution

```powershell
python scripts/simulate_telemetry.py --devices 3 --interval 1 --count 5 --scenario normal
```

Use `--count 0`, or omit `--count`, to run until `Ctrl+C` is pressed.

## What to understand

The simulator supports functional testing of industrial conveyor monitoring while preserving compatibility with the existing ingestion API and downstream services.

Use `scripts/load_test.py` for load and performance measurements.