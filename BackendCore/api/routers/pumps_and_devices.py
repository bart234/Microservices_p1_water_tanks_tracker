from fastapi import HTTPException,APIRouter,Depends, BackgroundTasks,Response,status
from fastapi.responses import JSONResponse
from BackendCore.models.models_pydantic_structures.water_structure import *
from BackendCore.models.models_data_base_structures.tab_pump_models import Pump_models
from BackendCore.models.models_data_base_structures.tab_pump_in_water_tank import Pumps_in_water_tanks
from BackendCore.models.models_data_base_structures.tab_container_list import Container_list
from BackendCore.infrastructure.database import get_db
from BackendCore.db_access_layer.db_mid_layer import RepositoryWaterTank,RepositoryPumpModels,RepositoryPumpInWaterTanks,RepositoryContainersList
from BackendCore.models.models_pydantic_structures.telemetry_request import TelemetryRequest
from BackendCore.main_logic.pump_history_generator import run_generator   
from BackendCore.settings.httpx_setting import TELEMETRY_COLLECTOR_URL
from BackendCore.main_logic.parse_telemetry_logic import parse_TelemetryRaw_to_cmd_args
from BackendCore.api.function_for_routers import validate_api_key,get_docker_client,get_parent_network,IMAGE_NAME_FOR_PUMP
from sqlalchemy.orm import Session
import datetime,uuid


router = APIRouter(prefix="/devices",tags=['devices'])


@router.post("/turn_on_pump",dependencies =[Depends(validate_api_key)])
async def run_pump_in_tank(telemetry_request: TelemetryRequest,db:Session = Depends(get_db)): 
    ''' it will create  external container to simulate IoT''' 
    try:
        #validate  request
        telemetry = TelemetryRequest.model_validate(telemetry_request)

        #convert  pydantic to list for cmd
        list_with_args = parse_TelemetryRaw_to_cmd_args(telemetry)        

        #get docker client, and id sensor_img do not exist - create one
        client = get_docker_client()

        #get parent container network and asign it to child containers
        parent_network = get_parent_network(client)

        #TODO: generate pupm_name -  should be created earlier in diffrent place, on adding pump, there is step where we starting it 
        pump_name = f"pump-{uuid.uuid4().hex[:12]}"
                
        #have to be detach - otherwise fast api will wait to container finish work
        #remove=True - it will be removed after job is done
        container = client.containers.run(
                image=IMAGE_NAME_FOR_PUMP,
                name=pump_name,
                network=parent_network,
                environment={"TELEMETRY_COLLECTOR_URL": TELEMETRY_COLLECTOR_URL},
                command=list_with_args, 
                restart_policy={"Name": "on-failure", "MaximumRetryCount": 3},
                detach=True)

        container.reload()

        #save container id and setting to db
        db_save_result = None
        try:
            repo = RepositoryContainersList(db)
            repo.add(Container_list(pump_id=pump_name,
                                    turned_on="on",
                                    container_id=container.short_id,
                                    container_status=container.status,
                                    launched_with_param=str(list_with_args),
                                    recent_start_time=datetime.datetime.now(datetime.timezone.utc)))
            await db.commit()
            db_save_result = f"saved: (container status: {container.status})"
        except Exception as e:
            await db.rollback()
            print(f'Issue during saving status of newly created container to db: {e}')
            db_save_result = f"error: (container status: {container.status})"
            
        return JSONResponse(status_code=status.HTTP_201_CREATED,
                            content={"status": "running", "container_id": container.short_id,"pump_id":pump_name,
                                     "db_status":db_save_result,'status':container.status})
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Container creation: failed: {e}")
    
@router.post("/delete_pump",dependencies =[Depends(validate_api_key)])
async def turn_off_pump_in_tank(pump_id:str,db:Session = Depends(get_db)):  
    # get container_id based on pump id
    try:
        repo = RepositoryContainersList(db)
        container_db_obj = await repo.get_by_specific_attr(pump_id,'pump_id')
        container_id = container_db_obj.container_id
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Error during gathering data from RepositoryContainersList: {e}")
    
    try:
        #get container_id from table
        client = get_docker_client()
        container = client.containers.get(container_id)
        container.stop()
        container.remove()

    except Exception as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Container delete: failed: {e}")

    db_status={'db_status': 'record not_changed','pump_id':None,'delete_time':None}
    try:
        #update db data about that container
        container_db_obj.pump_id= f'obsolete-{container_db_obj.pump_id}'
        container_db_obj.delete_time= datetime.datetime.now(datetime.timezone.utc)  
        await db.commit()
        await db.refresh(container_db_obj)
        db_status['db_status']="record changed"
        db_status['pump_id']=container_db_obj.pump_id
        db_status['delete_time']=container_db_obj.delete_time.isoformat()

    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Error during gathering data from RepositoryContainersList: {e}")    
    
    db_status['container_status']='deleted'
    return JSONResponse(status_code=status.HTTP_200_OK, content=db_status)


@router.post("/create_historic_data",dependencies =[Depends(validate_api_key)])
async def create_historical_data(telemetry_request: TelemetryRequest,background_task:BackgroundTasks):  
    #we do not check if anything - it is test area, you need to know what is required in json
    #parameters are described in: BackendCore.sensorTempalte.worker.py
    try:
        telemetry = TelemetryRequest.model_validate(telemetry_request)
        background_task.add_task(run_generator,telemetry.model_dump())    
        return Response(status_code=status.HTTP_200_OK)
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Telemetry_request: failed: {e}")
  
@router.get("/showpumpsforwatertank/{tank_tag}")
async def get_show_all_water_containers(tank_tag:str,db:Session = Depends(get_db)):
    try:
        repo_wt = RepositoryWaterTank(db)    
        t1_wt = await repo_wt.get_by_specific_attr(tank_tag,'tank_tag')

        if t1_wt is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Tank doesnt exist")
        else:
            repo_p_in_wt = RepositoryPumpInWaterTanks(db)
            pumps = await repo_p_in_wt.select_all_by_specific_attr(t1_wt.id,'water_tank_id').all()
            result = [
                {
                    "id": pump.id,
                    "device_id": pump.device_id,
                    "drop_date": "",
                    "last_service_date": "",
                    "model_id": pump.model_id,
                    "water_tank_id": pump.water_tank_id,
                } for pump in pumps ]  
            return result
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Telemetry_request: failed: {e}")
