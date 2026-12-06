from pydantic import BaseModel,Field
from typing import Literal

class TelemetryRequest(BaseModel):
    mode: Literal['batch','stream']
    model:Literal["abba12", "abba13", "abba14", "pump_m1", "pump_m2", "pump_a1", "pump_a2"]
    device_id: str 
    interval: str =  Field(
        pattern=r"^\d+[smh]$",
        examples=["5s", "5m", "2h"],
        description="Zakres czasu wstecz, np. '5s' (sekund), '5m' (min), '2hh' (godziny).",
    )    
    batch_size: int = Field(default=10)
    pump_on: bool = Field(default=False)
    generate_history: str | None = Field(
        default=None,
        pattern=r"^\d+[dhm]$",
        examples=["5d", "24h", "30m"],
        description="Zakres czasu wstecz, np. '5d' (dni), '24h' (godziny), '30m' (minuty).",
    )    
    showlogs: bool = Field(default=False)
