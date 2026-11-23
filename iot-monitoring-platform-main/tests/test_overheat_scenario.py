from scripts.simulate_telemetry import overheat_reading


def test_device_one_heats_progressively() -> None:
    temps = [overheat_reading(1, r)[0] for r in range(15)]

    assert temps == sorted(temps)
    assert temps[0] < 70
    assert temps[-1] == 100


def test_device_one_is_labeled_overheat() -> None:
    assert overheat_reading(1, 3)[2] == "overheat"


def test_other_devices_stay_normal() -> None:
    for device in (2, 3):
        temperature, humidity, kind = overheat_reading(device, 10)

        assert kind == "normal"
        assert 18 <= temperature <= 30