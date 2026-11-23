import argparse
import asyncio
import random
from datetime import datetime, timezone

import httpx

from shared.config import load_settings


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Send simulated IoT telemetry")
    parser.add_argument("--devices", type=int, default=3)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument(
        "--count",
        type=int,
        default=0,
        help="Messages to send; 0 runs until interrupted",
    )
    parser.add_argument(
        "--anomaly-rate",
        type=float,
        default=0.15,
        help="Probability (0 to 1) that a reading is anomalous",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Random seed to repeat the same simulation",
    )
    parser.add_argument(
        "--scenario",
        choices=["random", "overheat"],
        default="random",
        help="random: anomalies aleatoires | overheat: device-001 chauffe progressivement",
    )
    return parser.parse_args()


def normal_reading() -> tuple[float, float]:
    """Temperature 18-30 C, humidity 35-70 %."""
    return round(random.uniform(18, 30), 2), round(random.uniform(35, 70), 2)


def anomalous_reading() -> tuple[float, float, str]:
    """Return (temperature, humidity, kind) for an abnormal reading."""
    temperature, humidity = normal_reading()
    kind = random.choice(["temp_high", "temp_critical", "humidity_high"])
    if kind == "temp_high":
        temperature = round(random.uniform(71, 84), 2)  # Warning
    elif kind == "temp_critical":
        temperature = round(random.uniform(86, 100), 2)  # Critical
    else:
        humidity = round(random.uniform(81, 99), 2)  # Warning
    return temperature, humidity, kind


def overheat_reading(device_number: int, round_number: int) -> tuple[float, float, str]:
    """device-001 heats up by 6 C per round (25 -> 100 C); others stay normal."""
    temperature, humidity = normal_reading()
    if device_number == 1:
        temperature = round(min(25 + round_number * 6, 100), 2)
        return temperature, humidity, "overheat"
    return temperature, humidity, "normal"


async def simulate(
    devices: int,
    interval: float,
    count: int,
    anomaly_rate: float = 0.15,
    seed: int | None = None,
    scenario: str = "random",
) -> None:
    if devices < 1:
        raise ValueError("devices must be at least 1")
    if interval < 0:
        raise ValueError("interval cannot be negative")
    if count < 0:
        raise ValueError("count cannot be negative")
    if not 0 <= anomaly_rate <= 1:
        raise ValueError("anomaly_rate must be between 0 and 1")

    if seed is not None:
        random.seed(seed)

    ingestion_url = load_settings().ingestion_url.rstrip("/")
    sent = 0

    async with httpx.AsyncClient(timeout=10) as client:
        while count == 0 or sent < count:
            device_number = sent % devices + 1
            round_number = sent // devices
            kind = "normal"
            if scenario == "overheat":
                temperature, humidity, kind = overheat_reading(device_number, round_number)
            elif random.random() < anomaly_rate:
                temperature, humidity, kind = anomalous_reading()
            else:
                temperature, humidity = normal_reading()

            payload = {
                "device_id": f"device-{device_number:03d}",
                "temperature": temperature,
                "humidity": humidity,
                "recorded_at": datetime.now(timezone.utc).isoformat(),
            }
            response = await client.post(
                f"{ingestion_url}/telemetry",
                json=payload,
            )
            response.raise_for_status()
            sent += 1
            print(f"sent #{sent} [{kind}]: {payload}")
            await asyncio.sleep(interval)


if __name__ == "__main__":
    arguments = parse_args()
    try:
        asyncio.run(
            simulate(
                arguments.devices,
                arguments.interval,
                arguments.count,
                arguments.anomaly_rate,
                arguments.seed,
                arguments.scenario,
            )
        )
    except KeyboardInterrupt:
        print("simulation stopped")