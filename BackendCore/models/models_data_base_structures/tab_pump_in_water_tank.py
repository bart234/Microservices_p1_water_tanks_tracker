from sqlalchemy import Column,Integer,String,DateTime,Float, ForeignKey
from sqlalchemy.orm import relationship
from BackendCore.models.base import Base

class Pumps_in_water_tanks(Base):
    __tablename__='pumps_in_water_tanks'
    id = Column(Integer, primary_key=True)
    device_id  = Column(String, unique=True, nullable=False)
    drop_date = Column(DateTime(timezone=True),nullable=True)
    last_service_date = Column(DateTime(timezone=True),nullable=True)

    model_id = Column(Integer,ForeignKey("pump_models.id"),nullable=False)
    model = relationship("Pump_models", back_populates="pumps_in_water_tanks")  
    water_tank_id = Column(Integer,ForeignKey("water_tanks.id"),nullable=True)
    water_tank = relationship("db_WaterTanks", back_populates="pumps_in_water_tanks")
