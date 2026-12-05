"""Active-scan windows are requested once a minute where Home Assistant allows it."""
import importlib.util
from pathlib import Path
import unittest

SOURCE = Path(__file__).resolve().parent.parent / "custom_components/awox_connect_z"
spec = importlib.util.spec_from_file_location("awox_scanning", SOURCE / "scanning.py")
scanning = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scanning)


def new_api(hass, callback, match_dict, mode, *, scan_interval=None,
            scan_duration=None, replay=None):
    return None


def old_api(hass, callback, match_dict, mode):
    return None


class ActiveScanCadenceTests(unittest.TestCase):
    def test_new_home_assistant_gets_one_window_per_minute(self):
        self.assertEqual(
            scanning.active_scan_cadence_kwargs(new_api),
            {"scan_interval": 60.0, "scan_duration": 5.0},
        )

    def test_older_home_assistant_keeps_its_default(self):
        self.assertEqual(scanning.active_scan_cadence_kwargs(old_api), {})

    def test_uninspectable_callable_keeps_default(self):
        class Opaque:
            __signature__ = property(lambda self: (_ for _ in ()).throw(ValueError()))
            def __call__(self, *a, **k):
                return None
        self.assertEqual(scanning.active_scan_cadence_kwargs(Opaque()), {})

    def test_values_respect_home_assistant_minimums(self):
        # habluetooth rejects intervals below 60 s and windows below 5 s.
        self.assertGreaterEqual(scanning.ACTIVE_SCAN_INTERVAL_SECONDS, 60.0)
        self.assertGreaterEqual(scanning.ACTIVE_SCAN_DURATION_SECONDS, 5.0)

    def test_setup_passes_the_cadence_to_the_status_callback(self):
        init = (SOURCE / "__init__.py").read_text()
        self.assertIn(
            "active_scan_cadence_kwargs(bluetooth.async_register_callback)", init
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
