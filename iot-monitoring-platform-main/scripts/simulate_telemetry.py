import argparse
import asyncio
import random
from datetime import datetime, timezone

import httpx

from shared.config import load_settings


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Simulate IoT telemetry for industrial conveyor motors and electrical control cabinets"
    )
    parser.add_argument("--devices", type=int, default=3)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument(
        "--count",
        type=int,
        default=0,
        help="Messages to send; 0 runs until interrupted",
    )
    parser.add_argument(
        "--scenario",
        choices=["normal", "motor_overheat", "excessive_humidity"],
        default="normal",
        help="normal: fonctionnement normal | motor_overheat: surchauffe du moteur | excessive_humidity: humidite excessive",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Random seed to repeat the same simulation",
    )
    return parser.parse_args()


def normal_reading() -> tuple[float, float]:
    """Return normal motor temperature (40-60 C) and cabinet humidity (30-60%)."""
    temperature = round(random.uniform(40, 60), 2)
    humidity = round(random.uniform(30, 60), 2)
    return temperature, humidity


def motor_overheat_reading(
    device_number: int, round_number: int
) -> tuple[float, float, str]:
    """Gradually increase the first conveyor motor temperature up to 100 C."""
    temperature, humidity = normal_reading()

    if device_number == 1:
        temperature = round(min(45 + round_number * 5, 100), 2)
        return temperature, humidity, "motor_overheat"

    return temperature, humidity, "normal"


def excessive_humidity_reading(
    device_number: int, round_number: int
) -> tuple[float, float, str]:
    """Gradually increase humidity inside the first conveyor electrical cabinet."""
    temperature, humidity = normal_reading()

    if device_number == 1:
        humidity = round(min(40 + round_number * 5, 100), 2)
        return temperature, humidity, "excessive_humidity"

    return temperature, humidity, "normal"


async def simulate(
    devices: int,
    interval: float,
    count: int,
    seed: int | None = None,
    scenario: str = "normal",
) -> None:
    if devices < 1:
        raise ValueError("devices must be at least 1")
    if interval < 0:
        raise ValueError("interval cannot be negative")
    if count < 0:
        raise ValueError("count cannot be negative")

    if seed is not None:
        random.seed(seed)

    ingestion_url = load_settings().ingestion_url.rstrip("/")
    sent = 0

    async with httpx.AsyncClient(timeout=10) as client:
        while count == 0 or sent < count:
            device_number = sent % devices + 1
            round_number = sent // devices

            if scenario == "motor_overheat":
                temperature, humidity, kind = motor_overheat_reading(
                    device_number, round_number
                )
            elif scenario == "excessive_humidity":
                temperature, humidity, kind = excessive_humidity_reading(
                    device_number, round_number
                )
            else:
                temperature, humidity = normal_reading()
                kind = "normal"

            payload = {
                "device_id": f"convoyeur-{device_number:02d}",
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
                arguments.seed,
                arguments.scenario,
            )
        )
    except KeyboardInterrupt:
        print("simulation stopped")
