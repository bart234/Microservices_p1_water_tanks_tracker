from pydantic import BaseModel,Field,ConfigDict

class RawTelemetry_IN(BaseModel):
    model_config = ConfigDict(extra="forbid")
    model:str = Field(max_length=20)
    device_id: str = Field(max_length=25)
    details: str = Field(max_length=1)
    raw_data:str
