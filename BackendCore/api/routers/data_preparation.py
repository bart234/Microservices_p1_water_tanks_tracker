from fastapi import APIRouter,Depends, Response, status
from fastapi.responses import JSONResponse
from BackendCore.models.models_pydantic_structures.water_structure import *
from BackendCore.models.models_data_base_structures.tab_water_structure import db_WaterTanks,db_TanksFeatures
from BackendCore.models.models_data_base_structures.tab_pump_models import Pump_models
from BackendCore.models.models_data_base_structures.tab_pump_in_water_tank import Pumps_in_water_tanks
from BackendCore.models.models_data_base_structures.tab_maintenence_data import MaintenenceData_tab
from BackendCore.infrastructure.database import get_db
from BackendCore.db_access_layer.db_mid_layer import (RepositoryWaterTank,RepositoryPumpModels,\
                                                      RepositoryPumpInWaterTanks,RepositoryWaterTankFeatures,RepositoryMaintenenceData)
from BackendCore.api.function_for_routers import validate_api_key
from sqlalchemy.orm import Session
import datetime,uuid, asyncio


router = APIRouter(prefix="/test_and_data",tags=['test_and_data'])


@router.get("/add_test_tanks",dependencies =[Depends(validate_api_key)])
async def add_two_tanks_and_features(db:Session = Depends(get_db)):
    try:
        repo = RepositoryWaterTank(db)
        wt1=db_WaterTanks(tank_tag='t1',
                            name='my_test_tank',
                            capacity=10,
                            owner='admin')
        result =repo.add(wt1)    
        wt2=db_WaterTanks(tank_tag='t2',
                            name='my_test_tank',
                            capacity=10,
                            owner='admin')
        result2=repo.add(wt2)

        wtf1=db_TanksFeatures(tank_tag='t1',
                                water_tank_power=0,
                                valve_status=0,
                                details_sms_service_contact='123456789',
                                details_email_service_contact='my_tank1@gmail.com')
        wtf2=db_TanksFeatures(tank_tag='t2',
                                water_tank_power=0,
                                valve_status=0,
                                details_sms_service_contact='234567891',
                                details_email_service_contact='my_tank2@gmail.com')
        repo_wtf=RepositoryWaterTankFeatures(db)
        repo_wtf.add(wtf1)
        repo_wtf.add(wtf2)    
        #db.flush()          #we force to generate id without connection close
        repo_maitenence = RepositoryMaintenenceData(db)
        maitenence_wt1=repo_maitenence.add(MaintenenceData_tab(tank_tag=wtf1.tank_tag,
                                    correlation_id=uuid.uuid4().hex))
        maitenence_wt2=repo_maitenence.add(MaintenenceData_tab(tank_tag=wtf2.tank_tag,
                                    correlation_id=uuid.uuid4().hex))    
        await db.commit()
        print(f"Log[{wt1.tank_tag}] - WT created")
        print(f"Log[{wt2.tank_tag}] - WT created")
        print(f"Log[{maitenence_wt1.correlation_id}][{wt1.tank_tag}] - WT and WTF created")
        print(f"Log[{maitenence_wt2.correlation_id}][{wt2.tank_tag}] - WT and WTF created")
        return Response(status_code=status.HTTP_201_CREATED)
    except Exception as e:
        await db.rollback()
            
    
@router.get("/add_pumps_types",dependencies =[Depends(validate_api_key)])
async def add_pumps_types(db:Session = Depends(get_db)):
    try:
        repo = RepositoryPumpModels(db)
        pumps_to_create = [['abba12','ab12','BBInc.',22.2],
                        ['abba13','ab13','BBInc.',50.2],
                        ['abba14','ab14','BBInc.',60.2],
                        ['pump_m1','m12','BBInc.',75.10],
                        ['pump_m2','mb12','BBInc.',90.0],
                        ['pump_a1','a2','ABInc.',95.0],
                        ['pump_a2','a2','ABInc.',100.19],
                        ]
        
        for el in pumps_to_create:
            repo.add(Pump_models(model_full_name=el[0],
                            model_short=el[1],
                            producer=el[2],
                            price=el[3]))
        await db.commit()
        return Response(status_code=status.HTTP_201_CREATED)
    except Exception as e:
        await db.rollback()
        return Response(content=f"ERROR: {e}",status_code=status.HTTP_400_BAD_REQUEST)

@router.get("/assign_pump_to_tank",dependencies =[Depends(validate_api_key)])
async def add_pumps_to_test_tanks_with_specification(db:Session = Depends(get_db)):
    try:
        repo_wt = RepositoryWaterTank(db)
        repo_p = RepositoryPumpModels(db)
        #get tank    
        t1_wt = await repo_wt.get_by_specific_attr('t1','tank_tag')
        t1_pump = await repo_p.get_by_specific_attr('ab14','model_short')
        device_id = uuid.uuid4().hex
        repo_p_in_wt = RepositoryPumpInWaterTanks(db)
        p_in_wt = Pumps_in_water_tanks(device_id=device_id,
                                    drop_date=datetime.datetime.now(),
                                    last_service_date = None,
                                    model_id = t1_pump.id,
                                    water_tank_id = t1_wt.id )
        repo_p_in_wt.add(p_in_wt)
        device_id2 = uuid.uuid4().hex
        t1_pump2 = await repo_p.get_by_specific_attr('a2','model_short')
        p_in_wt2 = Pumps_in_water_tanks(device_id=device_id2,
                                    drop_date=datetime.datetime.now(),
                                    last_service_date = None,
                                    model_id = t1_pump2.id,
                                    water_tank_id = t1_wt.id )
        repo_p_in_wt.add(p_in_wt2)
        

        #get tank    
        t1_wt = await repo_wt.get_by_specific_attr('t2','tank_tag')
        device_id3 = uuid.uuid4().hex
        repo_p_in_wt = RepositoryPumpInWaterTanks(db)
        p_in_wt3 = Pumps_in_water_tanks(device_id=device_id3,
                                    drop_date=datetime.datetime.now(),
                                    last_service_date = None,
                                    model_id = t1_pump.id,
                                    water_tank_id = t1_wt.id )
        repo_p_in_wt.add(p_in_wt3)
        await db.commit()
        return Response(status_code=status.HTTP_201_CREATED)
    except Exception as e:
        await db.rollback()
        return Response(content=f"ERROR: {e}",status_code=status.HTTP_400_BAD_REQUEST)