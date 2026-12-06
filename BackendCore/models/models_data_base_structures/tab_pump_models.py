from sqlalchemy import Column,Integer,String,Float
from sqlalchemy.orm import relationship
from BackendCore.models.base import Base

class Pump_models(Base):
    __tablename__='pump_models'
    id = Column(Integer, primary_key=True)
    model_full_name = Column(String)
    model_short = Column(String)
    producer =Column(String)
    price=Column(Float)  
    pumps_in_water_tanks = relationship("Pumps_in_water_tanks",back_populates="model")