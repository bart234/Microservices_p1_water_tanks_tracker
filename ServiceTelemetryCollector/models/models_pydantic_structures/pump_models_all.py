from ServiceTelemetryCollector.models.models_pydantic_structures.pump_model_template import PumpTelemetryTemplate, PumpTelemetryAdvTemplate

# {"device_id": "pump-002", "model": "abba12", "timestamp": "2026-11-28T21:00:32Z", "depth_cm": 51.62}, 
# {"device_id": "pump-002", "model": "abba13", "timestamp": "2026-11-28T21:03:29Z", "depth_cm": 51.55, "battery_pct": 97.2, "bottom_offset_cm": 5.28}
# {"device_id": "pump-002", "model": "abba14", "timestamp": "2026-11-28T21:05:00Z", "depth_cm": 49.98, "battery_pct": 97.2, "temperature_c": 15.76}
# {"device_id": "pump-002", "model": "pump_m1", "timestamp": "2026-11-28T21:05:27Z", "depth_cm": 50.64, "pump_state": 1, "pipe_in_mm": 50, "pipe_out_mm": 40, "flow_in_lps": 0.59, "flow_out_lps": 2.55, "power_kw": 1.106, "pressure_bar": 1.75}
# {"device_id": "pump-002", "model": "pump_m2", "timestamp": "2026-11-28T21:06:04Z", "depth_cm": 48.25, "pump_state": 1, "pipe_in_mm": 160, "pipe_out_mm": 110, "flow_in_lps": 2.58, "flow_out_lps": 18.6, "power_kw": 7.647, "pressure_bar": 4.0, "temperature_c": 840.32}
# {"device_id": "pump-002", "model": "pump_a1", "timestamp": "2026-11-28T21:06:35Z", "depth_cm": 51.77, "pump_state": 0, "pipe_in_mm": 75, "pipe_out_mm": 50, "flow_in_lps": 1.92, "flow_out_lps": 0.0, "power_kw": 0.02, "pressure_bar": 0.07}
# {"device_id": "pump-002", "model": "pump_a2", "timestamp": "2026-11-28T21:07:26Z", "depth_cm": 48.65, "pump_state": 0, "pipe_in_mm": 110, "pipe_out_mm": 75, "flow_in_lps": 1.73, "flow_out_lps": 0.0, "power_kw": 0.02, "pressure_bar": 0.15, "temperature_c": 10.0}

class Model_abba12(PumpTelemetryTemplate):
    model: str = "abba12"    

class Model_abba13(PumpTelemetryTemplate):
    model: str = "abba13"
    battery_pct:float 
    bottom_offset_cm: float

class Model_abba14(PumpTelemetryTemplate):
    model: str = "abba14"
    battery_pct:float 
    temperature_c: float

class Model_pump_a1(PumpTelemetryAdvTemplate):
    model: str = "pump_a1"

class Model_pump_a2(PumpTelemetryAdvTemplate):
    model: str = "pump_a2"
    temperature_c: float

class Model_pump_m1(PumpTelemetryAdvTemplate):
    model: str = "pump_m1"

class Model_pump_m2(PumpTelemetryAdvTemplate):
    model: str = "pump_m2"
    temperature_c: float

MODEL_MAP: dict[str, type[PumpTelemetryTemplate]] = {
    "abba12" :Model_abba12,
    "abba13" :Model_abba13,
    "abba14" :Model_abba14,
    "pump_a1" :Model_pump_a1,
    "pump_a2" :Model_pump_a2,
    "pump_m1" :Model_pump_m1,
    "pump_m2" :Model_pump_m2,
}