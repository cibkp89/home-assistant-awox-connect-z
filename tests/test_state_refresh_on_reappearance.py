"""A lamp that returns after a power cycle is asked for its state once."""
import asyncio
import types
import unittest
from unittest.mock import patch

import test_status_confirmation as fx
from awox112 import light as light_module
from awox112.advertisement import lamp_state_from_fields


def lamp_state(*, on: bool):
    state = lamp_state_from_fields(
        mesh_id=fx.MID, mode=0x01 if on else 0x00, brightness=200,
        mired=370, hue=0, saturation=0,
    )
    assert state is not None
    return types.SimpleNamespace(as_lamp_state=lambda: state)


class ReappearanceRefreshTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.fixture = fx.Tests()
        self.fixture.setUp()
        self.now = [1000.0]
        clock = types.SimpleNamespace(monotonic=lambda: self.now[0])
        self._clock = patch.object(light_module, "time", clock)
        self._clock.start()

    def tearDown(self):
        self._clock.stop()
        self.fixture.tearDown()

    def entity(self, *, known_off: bool = True):
        _, client, _ = self.fixture.setup_group("correct", on=False)
        entity = fx.AwoxConnectZLight(client, {"mesh_id": fx.MID},
                                      minimum_command_interval_ms=0)
        entity.hass = fx.Hass()
        client.manager = entity._manager
        if known_off:
            entity._manager.set_state(fx.S(True, False))
        entity._attr_is_on = False
        entity._was_available = True
        published = []
        entity.async_write_ha_state = lambda: published.append(entity._attr_is_on)
        return entity, published

    async def settle(self, entity):
        task = entity._state_refresh_task
        if task is not None:
            await asyncio.wait_for(task, 2)

    def power_cycle(self, entity, seconds):
        entity._async_availability_changed(False)
        self.now[0] += seconds
        entity._async_availability_changed(True)

    async def test_reappearance_reads_real_state(self):
        entity, _ = self.entity()
        calls = []

        async def status():
            calls.append(1)
            return lamp_state(on=False)

        entity._executor.async_initial_status = status
        self.power_cycle(entity, 60)
        await self.settle(entity)
        self.assertEqual(calls, [1])
        self.assertFalse(entity._attr_is_on)
        self.assertTrue(entity._manager.state.known)

    async def test_reappearance_reports_on_when_lamp_is_on(self):
        entity, _ = self.entity()

        async def status():
            return lamp_state(on=True)

        entity._executor.async_initial_status = status
        self.power_cycle(entity, 60)
        await self.settle(entity)
        self.assertTrue(entity._attr_is_on)

    async def test_failed_lookup_keeps_display_and_unknown_state(self):
        entity, _ = self.entity()

        async def status():
            raise TimeoutError("lamp did not answer")

        entity._executor.async_initial_status = status
        self.power_cycle(entity, 60)
        await self.settle(entity)
        # No guessed default: the next status advertisement corrects it.
        self.assertFalse(entity._attr_is_on)
        self.assertFalse(entity._manager.state.known)

    async def test_short_dropout_is_not_a_power_cycle(self):
        entity, _ = self.entity()
        calls = []

        async def status():
            calls.append(1)
            return lamp_state(on=True)

        entity._executor.async_initial_status = status
        self.power_cycle(entity, 5)
        await self.settle(entity)
        self.assertEqual(calls, [])
        self.assertFalse(entity._attr_is_on)
        self.assertTrue(entity._manager.state.known)

    async def test_startup_refresh_keeps_restored_state_on_failure(self):
        entity, _ = self.entity(known_off=False)

        async def status():
            raise TimeoutError("lamp did not answer")

        entity._executor.async_initial_status = status
        entity._async_schedule_state_refresh()
        await self.settle(entity)
        self.assertFalse(entity._attr_is_on)

    async def test_unload_cancels_running_refresh(self):
        entity, _ = self.entity()
        started = asyncio.Event()

        async def status():
            started.set()
            await asyncio.sleep(10)

        entity._executor.async_initial_status = status
        self.power_cycle(entity, 60)
        await asyncio.wait_for(started.wait(), 2)
        entity._async_cancel_command_worker()
        with self.assertRaises(asyncio.CancelledError):
            await entity._state_refresh_task

    async def test_startup_refresh_waits_before_connecting(self):
        entity, _ = self.entity(known_off=False)
        calls = []

        async def status():
            calls.append(1)
            return lamp_state(on=True)

        entity._executor.async_initial_status = status
        entity._async_schedule_state_refresh(delay=0.05)
        await asyncio.sleep(0.01)
        self.assertEqual(calls, [])
        await self.settle(entity)
        self.assertEqual(calls, [1])
        self.assertTrue(entity._attr_is_on)

    def test_startup_delay_gives_proxies_time_to_reconnect(self):
        self.assertGreaterEqual(light_module.STARTUP_REFRESH_DELAY_SECONDS, 10.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
