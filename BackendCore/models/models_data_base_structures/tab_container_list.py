from sqlalchemy import Column,Integer,String,DateTime,func
from BackendCore.models.base import Base


class Container_list(Base):
    __tablename__='container_list'
    id = Column(Integer, primary_key=True)
    pump_id= Column(String)    
    turned_on = Column(String)
    container_id=Column(String)
    container_status=Column(String)
    launched_with_param=Column(String)  
    deploy_time = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    recent_start_time = Column(DateTime(timezone=True), nullable=False)
    recent_stop_time = Column(DateTime(timezone=True), nullable=True)
    delete_time = Column(DateTime(timezone=True), nullable=True)