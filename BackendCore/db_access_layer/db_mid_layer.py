from abc import ABC
from typing import TypeVar,Type,Optional
from BackendCore.models.models_pydantic_structures.water_structure import *
from BackendCore.models.models_data_base_structures.tab_water_structure import *
from BackendCore.models.models_data_base_structures.tab_notification import Notification_tab
from BackendCore.models.models_data_base_structures.tab_maintenence_data import MaintenenceData_tab
from BackendCore.models.models_data_base_structures.tab_pump_models import Pump_models
from BackendCore.models.models_data_base_structures.tab_pump_in_water_tank import Pumps_in_water_tanks
from BackendCore.models.models_data_base_structures.tab_raw_telemetry_data import Raw_telemetry
from BackendCore.models.models_data_base_structures.tab_container_list import Container_list
from sqlalchemy.orm import Session
from sqlalchemy import select,update,delete

T=TypeVar("T")

#[T] - required python > s3.12
class SQLAlchemyRepository[T](ABC):
    def __init__(self,session: Session, model: Type[T]):
        self.model = model
        self.session = session

    #----------------- ADD ---------------------
    #synch - object will be added later to sesion
    def add(self,data:T) -> T:
        new_data = data #object will be updated with id after save
        self.session.add(new_data)
        return new_data

    #--------------- SELECT -------------------
    async def get_by_specific_attr(self,attr_value:str,attr_name: str)->Optional[T]:
        is_column =getattr(self.model,attr_name,None)
        if is_column is not None:
            query =  select(self.model).where(is_column==attr_value)
            result = await self.session.scalar(query)
            return result    
        else:
            raise ValueError(f"{self.model.__name__} do not have attr {attr_name!r}")

    async def select_all(self):
        query =  select(self.model)
        result = await self.session.scalars(query)
        return result

    async def select_all_by_specific_attr(self,attr_value:str,attr_name: str):
        '''return type scalars - to extract it use .all() and iterate on that'''
        is_column =getattr(self.model,attr_name,None)
        if is_column is not None:
            query = select(self.model).where(is_column==attr_value)
            result = await self.session.scalars(query)
            return result
        else:
            raise ValueError(f"{self.model.__name__} do not have attr {attr_name!r}")

    #--------------- DELETE -------------------
    async def delete_by_id(self,id:int)->bool:        
        del_query = delete(self.model).where(self.model.id==id)
        result = await self.session.execute(del_query)
        return (result.rowcount > 0 )    
    
    async def delete_object(self,obj:T)->bool:        
        return await self.delete_by_id(obj.id) 

class WaterTankFunctionality[T](SQLAlchemyRepository):        
    def __init__(self,session: Session, model: Type[T]):
        self.model = model
        self.session = session

    #function sfor that watertank functionality and below    
    async def get_specific_attr(self,tank_tag:str,attr_name: str):
        try:
            return  getattr(await self.get(tank_tag),attr_name)  
        except:
            return None   

    #--------------- SELECT -------------------
    async def get(self,tank_tag:str)->Optional[T]:
        ''' get by tank_tag
        '''
        query = select(self.model).where(getattr(self.model,'tank_tag')==tank_tag)
        result = await self.session.scalar(query)
        return result    

    #--------------- UPDATE -------------------
    async def update(self,tank_tag:str,attr_to_change: str,new_value)->bool:        
        upd_query = update(self.model).\
                    where(getattr(self.model,'tank_tag')==tank_tag).\
                    values({getattr(self.model,attr_to_change):new_value})
        result = await self.session.execute(upd_query)
        return result.rowcount >0

    async def update_and_return(self,tank_tag:str,attr_to_change: str,new_value)->Optional[T]:
        if await self.update(tank_tag,attr_to_change,new_value) >0:
            return self.get(tank_tag)
        else:
            None

    #--------------- DELETE -------------------
    async def delete(self,tank_tag:str)->bool:        
        del_query = delete(self.model).where(getattr(self.model,'tank_tag')==tank_tag)
        result = await self.session.execute(del_query)
        return result.rowcount > 0

class RepositoryWaterTank(WaterTankFunctionality[db_WaterTanks]):
    def __init__(self, session):
        super().__init__(session, db_WaterTanks)
    #custom one functionality for that class


class RepositoryWaterTank(WaterTankFunctionality[db_WaterTanks]):
    def __init__(self, session):
        super().__init__(session, db_WaterTanks)
   
 
class RepositoryWaterTankFeatures(WaterTankFunctionality[db_TanksFeatures]):
    def __init__(self, session):
        super().__init__(session, db_TanksFeatures)

class RepositoryNotification_tab(WaterTankFunctionality[Notification_tab]):
    def __init__(self, session):
        super().__init__(session, Notification_tab)

class RepositoryMaintenenceData(SQLAlchemyRepository[MaintenenceData_tab]):
    def __init__(self,session: Session):
        self.model = MaintenenceData_tab
        self.session = session
    
    async def get_corr_id(self,tank_tag:str)-> str | None:
        query =  select(self.model).where(getattr(self.model,'tank_tag')==tank_tag)
        result = await self.session.scalar(query)
        try:
            return result.correlation_id  
        except:
            return None

class RepositoryPumpModels(WaterTankFunctionality[Pump_models]):
    def __init__(self, session):
        super().__init__(session, Pump_models)

class RepositoryPumpInWaterTanks(WaterTankFunctionality[Pumps_in_water_tanks]):
    def __init__(self, session):
        super().__init__(session, Pumps_in_water_tanks)

class RepositoryRawTelemetry(WaterTankFunctionality[Raw_telemetry]):
    def __init__(self, session):
        super().__init__(session, Raw_telemetry)

class RepositoryContainersList(WaterTankFunctionality[Container_list]):
    def __init__(self, session):
        super().__init__(session, Container_list)