"""Daemon for the Horiba Synapse PLUS camera (CCD only) using the horiba_sdk."""

from __future__ import annotations

import asyncio
import pathlib
import threading
from typing import Any, Dict, Optional

from yaqd_core import HasMeasureTrigger

from horiba_sdk.communication import Command
from horiba_sdk.core.acquisition_format import AcquisitionFormat
from horiba_sdk.core.clean_count_mode import CleanCountMode
from horiba_sdk.core.timer_resolution import TimerResolution
from horiba_sdk.core.x_axis_conversion_type import XAxisConversionType
from horiba_sdk.devices import DeviceManager
from horiba_sdk.devices.single_devices import ChargeCoupledDevice
from horiba_sdk.icl_error import AbstractError


class SynapsePlus(HasMeasureTrigger):
    """Yaq daemon for Synapse PLUS CCD via horiba_sdk."""

    _kind = "synapseplus"
    _config_schema = {
        "icl_ip": {"type": "string", "default": "127.0.0.1"},
        "icl_port": {"type": "string", "default": "25010"},
        "start_icl": {"type": "boolean", "default": True},
        "enable_binary_messages": {"type": "boolean", "default": True},
        "enable_logging": {"type": "boolean", "default": False},
        "device_index": {"type": "integer", "default": -1},
        "serial_number": {"type": "string", "default": ""},
        "open_shutter": {"type": "boolean", "default": True},
        "loop_at_startup": {"type": "boolean", "default": False},
        "async_timeout_s": {"type": "number", "default": 30},
    }
    _state_fields = {
        "connected": {"type": "boolean", "default": False},
        "ccd_index": {"type": "integer", "default": -1},
        "serial_number": {"type": "string", "default": ""},
        "device_type": {"type": "string", "default": ""},
        "chip_serial_number": {"type": "string", "default": ""},
    }

    def __init__(self, name: str, config: Dict[str, Any], config_filepath: pathlib.Path):
        super().__init__(name, config, config_filepath)
        self._connected = False
        self._manager: Optional[DeviceManager] = None
        self._ccd: Optional[ChargeCoupledDevice] = None
        self._ccd_config: Dict[str, Any] = {}
        self._horiba_loop: Optional[asyncio.AbstractEventLoop] = None
        self._horiba_loop_thread: Optional[threading.Thread] = None
        self._horiba_loop_ready = threading.Event()

    def _connect(self) -> None:
        """Connect to the camera via horiba_sdk (CCD only)."""
        if self._connected:
            return

        self._ensure_horiba_loop()
        self._manager = DeviceManager(
            start_icl=bool(self._config["start_icl"]),
            icl_ip=str(self._config["icl_ip"]),
            icl_port=str(self._config["icl_port"]),
            enable_binary_messages=bool(self._config["enable_binary_messages"]),
            enable_logging=bool(self._config["enable_logging"]),
        )
        self._run_async(self._manager.start())

        device_index = int(self._config["device_index"])
        serial_number = str(self._config["serial_number"]).strip()
        if device_index < 0:
            device_index = self._find_ccd_index(serial_number)

        self._ccd = self._get_ccd_by_index(device_index)
        self._run_async(self._ccd.open())
        self._ccd_config = self._run_async(self._ccd.get_configuration())

        self._connected = True
        self.set_state("connected", True)
        self.set_state("ccd_index", device_index)
        self.set_state("serial_number", serial_number)
        self.set_state("device_type", str(self._ccd_config.get("deviceType", "")))
        self.set_state("chip_serial_number", str(self._ccd_config.get("chipSerialNumber", "")))

    def _disconnect(self) -> None:
        """Disconnect from the camera."""
        if not self._connected:
            return

        if self._ccd is not None:
            self._run_async(self._ccd.close())
            self._ccd = None

        if self._manager is not None:
            self._run_async(self._manager.stop())
            self._manager = None

        self._connected = False
        self.set_state("connected", False)
        self._shutdown_horiba_loop()

    def close(self) -> None:
        """Close the daemon and release resources."""
        if self._connected:
            self._disconnect()
        super().close()

    async def _measure(self) -> Dict[str, Any]:
        if not self._connected:
            await asyncio.to_thread(self._connect)

        await asyncio.to_thread(self.acquisition_start)
        while await asyncio.to_thread(self.get_acquisition_busy):
            await asyncio.sleep(0.05)

        data = await asyncio.to_thread(self.get_acquisition_data)
        if not self._channel_names:
            self._channel_names = list(data.keys())
        return data

    def _ensure_horiba_loop(self) -> None:
        if self._horiba_loop is not None:
            return

        self._horiba_loop = asyncio.new_event_loop()
        self._horiba_loop_ready.clear()

        def _run_loop() -> None:
            asyncio.set_event_loop(self._horiba_loop)
            self._horiba_loop_ready.set()
            self._horiba_loop.run_forever()

        self._horiba_loop_thread = threading.Thread(target=_run_loop, name="synapseplus-async", daemon=True)
        self._horiba_loop_thread.start()
        self._horiba_loop_ready.wait(timeout=5)

    def _shutdown_horiba_loop(self) -> None:
        if self._horiba_loop is None:
            return

        self._horiba_loop.call_soon_threadsafe(self._horiba_loop.stop)
        if self._horiba_loop_thread is not None:
            self._horiba_loop_thread.join(timeout=2)
        self._horiba_loop = None
        self._horiba_loop_thread = None

    def _run_async(self, coro: Any) -> Any:
        self._ensure_horiba_loop()
        timeout = float(self._config["async_timeout_s"])
        future = asyncio.run_coroutine_threadsafe(coro, self._horiba_loop)
        return future.result(timeout=timeout)

    def _ensure_connected(self) -> ChargeCoupledDevice:
        if not self._connected or self._ccd is None:
            raise RuntimeError("CCD is not connected")
        return self._ccd

    def _get_ccd_by_index(self, device_index: int) -> ChargeCoupledDevice:
        if self._manager is None:
            raise RuntimeError("Device manager is not initialized")

        for ccd in self._manager.charge_coupled_devices:
            if ccd.id() == device_index:
                return ccd

        return ChargeCoupledDevice(device_index, self._manager.communicator, self._manager._icl_error_db)

    def _handle_errors(self, errors: list[str]) -> None:
        if self._manager is None:
            raise RuntimeError("Device manager is not initialized")
        for error in errors:
            icl_error: AbstractError = self._manager._icl_error_db.error_from(error)
            icl_error.log()
            raise RuntimeError(f"Error from ICL: {icl_error.message()}")

    def _find_ccd_index(self, serial_number: str) -> int:
        if self._manager is None:
            raise RuntimeError("Device manager is not initialized")

        response = self._run_async(self._manager.communicator.request_with_response(Command("ccd_list", {})))
        if response.errors:
            self._handle_errors(response.errors)

        devices = response.results.get("devices", [])
        if not devices:
            raise RuntimeError("No CCD devices discovered")

        if not serial_number:
            return int(devices[0]["index"])

        serial_number_normalized = serial_number.strip().lower()
        for device in devices:
            device_serial = str(device.get("serialNumber", "")).strip().lower()
            if serial_number_normalized in device_serial:
                return int(device["index"])

        raise RuntimeError(f"CCD serial number not found: {serial_number}")

    def _enum_from_value(self, enum_cls: Any, value: Any) -> Any:
        if isinstance(value, enum_cls):
            return value
        if isinstance(value, str):
            key = value.strip().upper()
            return enum_cls[key]
        return enum_cls(int(value))

    def get_configuration(self) -> Dict[str, Any]:
        ccd = self._ensure_connected()
        self._ccd_config = self._run_async(ccd.get_configuration())
        return dict(self._ccd_config)

    def get_chip_size(self) -> Dict[str, int]:
        ccd = self._ensure_connected()
        resolution = self._run_async(ccd.get_chip_size())
        return {"width": resolution.width, "height": resolution.height}

    def get_chip_temperature(self) -> float:
        ccd = self._ensure_connected()
        return float(self._run_async(ccd.get_chip_temperature()))

    def get_gain_token(self) -> int:
        ccd = self._ensure_connected()
        return int(self._run_async(ccd.get_gain_token()))

    def set_gain(self, gain_token: int) -> None:
        ccd = self._ensure_connected()
        self._run_async(ccd.set_gain(int(gain_token)))

    def get_speed_token(self) -> int:
        ccd = self._ensure_connected()
        return int(self._run_async(ccd.get_speed_token()))

    def set_speed(self, speed_token: int) -> None:
        ccd = self._ensure_connected()
        self._run_async(ccd.set_speed(int(speed_token)))

    def get_parallel_speed(self) -> int:
        ccd = self._ensure_connected()
        return int(self._run_async(ccd.get_parallel_speed()))

    def set_parallel_speed(self, parallel_speed_token: int) -> None:
        ccd = self._ensure_connected()
        self._run_async(ccd.set_parallel_speed(int(parallel_speed_token)))

    def get_fit_parameters(self) -> list[int]:
        ccd = self._ensure_connected()
        return list(self._run_async(ccd.get_fit_parameters()))

    def set_fit_parameters(self, fit_params: list[int]) -> None:
        ccd = self._ensure_connected()
        self._run_async(ccd.set_fit_parameters(list(fit_params)))

    def get_timer_resolution(self) -> int:
        ccd = self._ensure_connected()
        timer_resolution = self._run_async(ccd.get_timer_resolution())
        return int(timer_resolution.value)

    def set_timer_resolution(self, timer_resolution: Any) -> None:
        ccd = self._ensure_connected()
        value = self._enum_from_value(TimerResolution, timer_resolution)
        self._run_async(ccd.set_timer_resolution(value))

    def set_acquisition_format(self, number_of_rois: int, acquisition_format: Any) -> None:
        ccd = self._ensure_connected()
        value = self._enum_from_value(AcquisitionFormat, acquisition_format)
        self._run_async(ccd.set_acquisition_format(int(number_of_rois), value))

    def set_region_of_interest(
        self,
        roi_index: int = 1,
        x_origin: int = 0,
        y_origin: int = 0,
        x_size: int = 1024,
        y_size: int = 256,
        x_bin: int = 1,
        y_bin: int = 256,
    ) -> None:
        ccd = self._ensure_connected()
        self._run_async(
            ccd.set_region_of_interest(
                roi_index=roi_index,
                x_origin=x_origin,
                y_origin=y_origin,
                x_size=x_size,
                y_size=y_size,
                x_bin=x_bin,
                y_bin=y_bin,
            )
        )

    def set_x_axis_conversion_type(self, conversion_type: Any) -> None:
        ccd = self._ensure_connected()
        value = self._enum_from_value(XAxisConversionType, conversion_type)
        self._run_async(ccd.set_x_axis_conversion_type(value))

    def get_x_axis_conversion_type(self) -> int:
        ccd = self._ensure_connected()
        value = self._run_async(ccd.get_x_axis_conversion_type())
        return int(value.value)

    def set_acquisition_count(self, count: int) -> None:
        ccd = self._ensure_connected()
        self._run_async(ccd.set_acquisition_count(int(count)))

    def get_acquisition_count(self) -> int:
        ccd = self._ensure_connected()
        return int(self._run_async(ccd.get_acquisition_count()))

    def set_clean_count(self, count: int, mode: Any) -> None:
        ccd = self._ensure_connected()
        mode_value = self._enum_from_value(CleanCountMode, mode)
        self._run_async(ccd.set_clean_count(int(count), mode_value))

    def get_clean_count(self) -> Dict[str, Any]:
        ccd = self._ensure_connected()
        count, mode = self._run_async(ccd.get_clean_count())
        return {"count": int(count), "mode": int(mode.value)}

    def get_acquisition_data_size(self) -> int:
        ccd = self._ensure_connected()
        return int(self._run_async(ccd.get_acquisition_data_size()))

    def get_exposure_time(self) -> int:
        ccd = self._ensure_connected()
        return int(self._run_async(ccd.get_exposure_time()))

    def set_exposure_time(self, exposure_time: int) -> None:
        ccd = self._ensure_connected()
        self._run_async(ccd.set_exposure_time(int(exposure_time)))

    def get_trigger_input(self) -> Dict[str, Any]:
        ccd = self._ensure_connected()
        enabled, address, event, signal_type = self._run_async(ccd.get_trigger_input())
        return {
            "enabled": bool(enabled),
            "address": int(address),
            "event": int(event),
            "signal_type": int(signal_type),
        }

    def set_trigger_input(self, enabled: bool, address: int, event: int, signal_type: int) -> None:
        ccd = self._ensure_connected()
        self._run_async(ccd.set_trigger_input(bool(enabled), int(address), int(event), int(signal_type)))

    def get_signal_output(self) -> Dict[str, Any]:
        ccd = self._ensure_connected()
        enabled, address, event, signal_type = self._run_async(ccd.get_signal_output())
        return {
            "enabled": bool(enabled),
            "address": int(address),
            "event": int(event),
            "signal_type": int(signal_type),
        }

    def set_signal_output(self, enabled: bool, address: int, event: int, signal_type: int) -> None:
        ccd = self._ensure_connected()
        self._run_async(ccd.set_signal_output(bool(enabled), int(address), int(event), int(signal_type)))

    def get_acquisition_ready(self) -> bool:
        ccd = self._ensure_connected()
        return bool(self._run_async(ccd.get_acquisition_ready()))

    def acquisition_start(self, open_shutter: Optional[bool] = None) -> None:
        ccd = self._ensure_connected()
        if open_shutter is None:
            open_shutter = bool(self._config["open_shutter"])
        self._run_async(ccd.acquisition_start(bool(open_shutter)))

    def get_acquisition_busy(self) -> bool:
        ccd = self._ensure_connected()
        return bool(self._run_async(ccd.get_acquisition_busy()))

    def acquisition_abort(self) -> None:
        ccd = self._ensure_connected()
        self._run_async(ccd.acquisition_abort())

    def get_acquisition_data(self) -> Dict[str, Any]:
        ccd = self._ensure_connected()
        return dict(self._run_async(ccd.get_acquisition_data()))

    def set_center_wavelength(self, mono_index: float, center_wavelength: float) -> None:
        ccd = self._ensure_connected()
        self._run_async(ccd.set_center_wavelength(float(mono_index), float(center_wavelength)))

    def range_mode_center_wavelengths(
        self, monochromator_index: int, start_wavelength: float, end_wavelength: float, pixel_overlap: int
    ) -> list[float]:
        ccd = self._ensure_connected()
        return list(
            self._run_async(
                ccd.range_mode_center_wavelengths(
                    int(monochromator_index),
                    float(start_wavelength),
                    float(end_wavelength),
                    int(pixel_overlap),
                )
            )
        )

    def set_em_gain(self, gain: int) -> None:
        ccd = self._ensure_connected()
        self._run_async(ccd.set_em_gain(int(gain)))

    def get_em_gain(self) -> int:
        ccd = self._ensure_connected()
        return int(self._run_async(ccd.get_em_gain()))
