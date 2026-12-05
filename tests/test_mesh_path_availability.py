"""A learned mesh route alone must not make a powered-off lamp available."""
import importlib.util
from pathlib import Path
import sys
import types
import unittest

SOURCE = Path(__file__).resolve().parent.parent / "custom_components/awox_connect_z"
spec = importlib.util.spec_from_file_location("awox_availability", SOURCE / "availability.py")
availability = importlib.util.module_from_spec(spec)
sys.modules["awox_availability"] = availability
spec.loader.exec_module(availability)
State = availability.AvailabilityState


class MeshPathAvailabilityTests(unittest.TestCase):
    def test_direct_evidence_is_available(self):
        for status in ("connected", "visible", "recently_connected"):
            self.assertTrue(State.is_available(status), status)

    def test_mesh_answer_is_available(self):
        # The target itself answered through a gateway: it has power.
        self.assertTrue(State.is_available("mesh_connected"))

    def test_mesh_route_alone_is_not_available(self):
        # Only a route and a visible gateway: the target may be switched off.
        self.assertFalse(State.is_available("mesh_available"))

    def test_unknown_and_unreachable_are_not_available(self):
        for status in (None, "unreachable"):
            self.assertFalse(State.is_available(status), status)

    def test_off_lamp_with_route_stays_unavailable_after_combining(self):
        combined = State.combine_status("unreachable", "mesh_available")
        self.assertEqual(combined, "mesh_available")
        self.assertFalse(State.is_available(combined))


if __name__ == "__main__":
    unittest.main(verbosity=2)
