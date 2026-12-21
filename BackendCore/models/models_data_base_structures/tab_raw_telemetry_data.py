from sqlalchemy import Column,Integer,String,DateTime,Index,func
from BackendCore.models.base import Base
import datetime
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy import JSON

class Raw_telemetry(Base):
    __tablename__='raw_telemetry'
    __table_args__ = (
        Index("idx_raw_telemetry_device_time","device_id", "event_timestamp"),
        {"schema": "raw"},
    )
    id = Column(Integer, primary_key=True)
    device_id= Column(String,nullable=False) 
    pump_model = Column(String)  
    event_timestamp=Column(DateTime(timezone=True), nullable=True)
    insert_time = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    payload = Column(JSON().with_variant(JSONB(), "postgresql"), nullable=False)