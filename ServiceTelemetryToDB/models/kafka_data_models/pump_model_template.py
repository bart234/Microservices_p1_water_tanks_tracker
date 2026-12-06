from pydantic import BaseModel,Field
from datetime import datetime

class PumpTelemetryTemplate(BaseModel):
    device_id: str = Field(max_length=25)
    model:str = Field(max_length=20)
    timestamp:datetime
    depth_cm:float   

class PumpTelemetryAdvTemplate(PumpTelemetryTemplate):
    pump_state:int 
    pipe_in_mm: int
    pipe_out_mm: int
    flow_in_lps: float
    flow_out_lps: float
    pressure_bar: float
    power_kw: float 