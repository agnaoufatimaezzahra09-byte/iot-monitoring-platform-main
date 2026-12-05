from scripts.simulate_telemetry import (
    motor_overheat_reading,
    excessive_humidity_reading,
)


def test_motor_temperature_increases_progressively() -> None:
    temps = [motor_overheat_reading(1, r)[0] for r in range(15)]

    assert temps == sorted(temps)
    assert temps[0] < 70
    assert temps[-1] == 100


def test_motor_overheat_is_labeled_correctly() -> None:
    assert motor_overheat_reading(1, 3)[2] == "motor_overheat"


def test_other_conveyors_stay_normal_during_overheat() -> None:
    for device in (2, 3):
        temperature, humidity, kind = motor_overheat_reading(device, 10)

        assert kind == "normal"
        assert 40 <= temperature <= 60
        assert 30 <= humidity <= 60


def test_cabinet_humidity_increases_progressively() -> None:
    humidities = [
        excessive_humidity_reading(1, r)[1] for r in range(15)
    ]

    assert humidities == sorted(humidities)
    assert humidities[0] < 70
    assert humidities[-1] == 100


def test_excessive_humidity_is_labeled_correctly() -> None:
    assert excessive_humidity_reading(1, 3)[2] == "excessive_humidity"


def test_other_conveyors_stay_normal_during_humidity_scenario() -> None:
    for device in (2, 3):
        temperature, humidity, kind = excessive_humidity_reading(device, 10)

        assert kind == "normal"
        assert 40 <= temperature <= 60
        assert 30 <= humidity <= 60
