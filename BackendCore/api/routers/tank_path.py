from fastapi import HTTPException,APIRouter,Depends,status
from fastapi.responses import JSONResponse
from BackendCore.models.models_pydantic_structures.water_structure import *
from BackendCore.models.models_data_base_structures.tab_notification import Notification_tab
from BackendCore.models.models_data_base_structures.tab_maintenence_data import MaintenenceData_tab
from BackendCore.infrastructure.database import get_db
from BackendCore.db_access_layer.db_mid_layer import RepositoryWaterTank, RepositoryWaterTankFeatures,\
        RepositoryNotification_tab, RepositoryMaintenenceData
from BackendCore.mappers.map_water_tanks_structures import Mapper_WaterTanks,Mapper_TankFeatures
from BackendCore.api.function_for_routers import validate_api_key, switch_specific_attr

from sqlalchemy.orm import Session
import datetime,uuid

router = APIRouter(prefix="/tank",tags=['tanks'])

WTF_LIST_OF_ATTR_TO_SET= list(WaterTankFeatures.model_fields.keys())[1:]

@router.post("/create",response_model=WaterTank,dependencies =[Depends(validate_api_key)])
async def post_create_tank(watertank_creation:WaterTankCreation,db:Session = Depends(get_db)):
    #TODO: check if tank_tag is not occupy
    dta_new_tank =WaterTank(tank_tag=str(uuid.uuid4())[0:12] if watertank_creation.tank_tag is None else watertank_creation.tank_tag,
                 name=watertank_creation.name,
                 capacity=watertank_creation.capacity,
                 owner=watertank_creation.owner
                 )  
    try:  
        tank_db_to_add = Mapper_WaterTanks.dta_to_db(dta_new_tank)
        repo_db_wt=RepositoryWaterTank(db)
        to_return = repo_db_wt.add(tank_db_to_add)

        dta_tank_features=WaterTankFeatures(tank_tag=dta_new_tank.tank_tag)
        tank_f_db_to_add =Mapper_TankFeatures.dta_to_db(dta_tank_features)    
        repo_db_wtf=RepositoryWaterTankFeatures(db)        
        saved_wtf = repo_db_wtf.add(tank_f_db_to_add)
        
        repo_maintenence = RepositoryMaintenenceData(db)
        maintenence_wt =MaintenenceData_tab(tank_tag=to_return.tank_tag,
                                            correlation_id=uuid.uuid4().hex)
        repo_maintenence.add(maintenence_wt)                    
        await db.commit()   
        
        #TODO: send info to kafka->('front_api_return_msg')-> kafka_api_front_printer 
        print(f"Log[{maintenence_wt.correlation_id}][{tank_db_to_add.tank_tag}] -WT and WTF created")
        return Mapper_WaterTanks.db_to_dta(to_return)
    
    except Exception as e:
        db.rollback()
        #TODO: log some error to logs not to user
        raise HTTPException(status_code=400, detail=f"Tank {dta_new_tank.name}: error during save")

@router.get("/get/{tank_tag}",response_model=WaterTank)
async def get_tank_by_tank_tag(tank_tag:str,db:Session = Depends(get_db)):
    db_wt=RepositoryWaterTank(db)
    value_to_return = await db_wt.get_by_specific_attr(tank_tag,'tank_tag')
    if value_to_return is None:
        raise HTTPException(status_code=400, detail=f"Tank: {tank_tag} do not exist")
    return Mapper_WaterTanks.db_to_dta(value_to_return)

@router.get("/showalltanks",response_model=list[WaterTank])
async def get_show_all_water_containers(db:Session = Depends(get_db)):
    try:
        repo = RepositoryWaterTank(db)    
        return [Mapper_WaterTanks.db_to_dta(el) for el in await repo.select_all()]
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Request: failed: {e}")


@router.get("/showallfeatures",response_model=list[WaterTankFeatures])
async def get_show_all_water_containers_features(db:Session = Depends(get_db)):
    try:
        repo=RepositoryWaterTankFeatures(db)
        a =  await repo.select_all()
        return [Mapper_TankFeatures.db_to_dta(el) for el in a]
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Request: failed: {e}")

@router.get("/{tank_tag}/getallfeatures",response_model=WaterTankFeatures)
async def get_tank_all_details(tank_tag:str,db:Session = Depends(get_db)):
    db_wtf=RepositoryWaterTankFeatures(db)
    wtf_db = await db_wtf.get(tank_tag)
    if wtf_db is None:
        raise HTTPException(status_code=400, detail=f"Tank: {tank_tag} do not exist")
    value_to_return = Mapper_TankFeatures.db_to_dta(wtf_db)
    return value_to_return        
    
@router.post("/{tank_tag}/switchoffswitchon",response_model=WaterTankStatusReturn)
async def post_tank_turnOff_turnOn(tank_tag:str,db:Session = Depends(get_db)):
    try:
        db_wt=RepositoryWaterTankFeatures(db)
        return_dict =await switch_specific_attr(db_wt,tank_tag,'water_tank_power')
        notif = Notification_tab(tank_tag=tank_tag,kafka_msg_group='water_tank_power',field_changed="turnOnOff",
                                new_value=return_dict['next_value'],process_flag=-1,
                                time_recive=datetime.datetime.now(datetime.timezone.utc),time_done=None)
        db_notifaction = RepositoryNotification_tab(db)
        db_notifaction.add(notif)
        await db.commit()
    except:
        await db.rollback()
        if return_dict is None:
                    raise HTTPException(status_code=400, detail=f"Tank: {tank_tag} do not exist")
    return WaterTankStatusReturn(tank_tag=return_dict['tank_tag'], status=return_dict['next_value'])

@router.post("/{tank_tag}/switch/{feature_name}",response_model=WaterTankOneFeatureStatus)
async def post_feature_turnOff_turnOn(tank_tag:str,feature_name:str,db:Session = Depends(get_db)): 
    if feature_name in WTF_LIST_OF_ATTR_TO_SET: 
        db_wtf = RepositoryWaterTankFeatures(db)
        return_dict = await switch_specific_attr(db_wtf,tank_tag,feature_name)  
        if return_dict is None:
            raise HTTPException(status_code=400, detail=f"Tank: {tank_tag} do not exist or table is missing") 
        #prepare notification action
        notif = Notification_tab(tank_tag=tank_tag,kafka_msg_group=feature_name,field_changed="turnOnOff",
                                        new_value=return_dict['next_value'],process_flag=-1,
                                        time_recive=datetime.datetime.now(datetime.timezone.utc),time_done=None,
                                        service_data=None )
        db_notifaction = RepositoryNotification_tab(db)
        db_notifaction.add(notif)

        await db.commit()        
        if return_dict is None:
                raise HTTPException(status_code=400, detail=f"Tank: {tank_tag} do not exist")      
        return WaterTankOneFeatureStatus(feature_name=feature_name,feature_status=bool(return_dict['next_value']))       
    else:
        raise HTTPException(status_code=400, detail=f"Feature: {feature_name} do not exist")

@router.get("/{tank_tag}/check/{feature_name}",response_model=WaterTankOneFeatureStatus)
async def get_feature_value_check(tank_tag:str,feature_name:str,db:Session = Depends(get_db)):  
    if feature_name in WTF_LIST_OF_ATTR_TO_SET:
        db_wtf = RepositoryWaterTankFeatures(db)
        result = await db_wtf.get_specific_attr(tank_tag,feature_name)
        if result is None:
            raise HTTPException(status_code=400, detail=f"Tank: {tank_tag} do not exist")
        return WaterTankOneFeatureStatus(feature_name=feature_name,feature_status=bool(result))  
    else:
        raise HTTPException(status_code=400, detail=f"Feature: {feature_name} do not exist")

