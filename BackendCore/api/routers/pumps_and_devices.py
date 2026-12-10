from fastapi import FastAPI,HTTPException,APIRouter,Depends, BackgroundTasks,Response,Security,status
from fastapi.security import APIKeyHeader
from fastapi.responses import JSONResponse
from BackendCore.models.models_pydantic_structures.water_structure import *
from BackendCore.models.models_data_base_structures.tab_pump_models import Pump_models
from BackendCore.models.models_data_base_structures.tab_pump_in_water_tank import Pumps_in_water_tanks
from BackendCore.models.models_data_base_structures.tab_container_list import Container_list
from BackendCore.infrastructure.database import get_db
from BackendCore.db_access_layer.db_mid_layer import RepositoryWaterTank,RepositoryPumpModels,RepositoryPumpInWaterTanks,RepositoryContainersList
from BackendCore.models.models_pydantic_structures.telemetry_request import TelemetryRequest
from BackendCore.main_logic.pump_history_generator import run_generator         
from BackendCore.settings.get_api_key import EXPECTED_API_KEY
from BackendCore.settings.httpx_setting import TELEMETRY_COLLECTOR_URL
from BackendCore.main_logic.parse_telemetry_logic import parse_TelemetryRaw_to_cmd_args
from sqlalchemy.orm import Session
import datetime,uuid,hmac
import docker,socket

router = APIRouter(prefix="/devices",tags=['devices'])

#DooD
#it is important to keep docker.from_env() lazy-on-demand, otherwise it crash parent at start 
#it conencts to docker daemon using mounted /var/run/docker.sock
#that mount socket have to be added under volume in docker-compose
IMAGE_NAME_FOR_PUMP = 'pump-image:latest'
PATH_TO_PUMP_IMAGE_DATA = "/app/BackendCore/sensorTemplate"


def create_image_for_pump(client):
    '''enriching client opj with image: if img exist, building will be skipped'''
    try:
        client.images.get(IMAGE_NAME_FOR_PUMP)
    except docker.errors.ImageNotFound:
        client.images.build(    
                            path=PATH_TO_PUMP_IMAGE_DATA,
                            tag=IMAGE_NAME_FOR_PUMP,
                            rm=True)

def get_parent_network(client):
    parent_id = socket.gethostname()
    parent_container =client.containers.get(parent_id)
    networks = list(parent_container.attrs['NetworkSettings']["Networks"].keys())
    return networks[0] if networks else "bridge"


def get_docker_client():
    try:
        client = docker.from_env()
        create_image_for_pump(client)
        return client
    except docker.errors.DockerException as e:
        raise HTTPException(status_code=500, detail=f"Docker socket unavailable: {str(e)}")

#Auth
API_KEY_NAME = "X-API-Key"
#auto_error  - if there will be no key - request will be rejected before it went to function
api_key_header = APIKeyHeader(name = API_KEY_NAME, auto_error=True)
#api_key :str = Security(api_key_header) - get value from header and pass it into variable
# hmac.compare_digest(api_key, EXPECTED_API_KEY): - it compare 2 texts in fix time,  
# designed to avoid catching  reject difference time if we will compare it by == - avoiding timming attack
async def validate_api_key(api_key :str = Security(api_key_header))-> str:  
    if not hmac.compare_digest(api_key, EXPECTED_API_KEY):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Wrong API Key",
            headers={"WWW-Authenticate": "APIKey"},
        )
    return api_key

@router.post("/turn_on_pump",dependencies =[Depends(validate_api_key)])
async def run_pump_in_tank(telemetry_request: TelemetryRequest,db:Session = Depends(get_db)): 
    ''' it will create  external container to simulate IoT''' 
    print("abba")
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
            db.commit()
            db_save_result = f"saved: (container status: {container.status})"
        except Exception as e:
            db.rollback()
            print(f'Issue during saving status of newly created container to db: {e}')
            db_save_result = f"error: (container status: {container.status})"

        
            
        return JSONResponse(status_code=200,
                            content={"status": "running", "container_id": container.short_id,"pump_id":pump_name,
                                     "db_status":db_save_result,'status':container.status})
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Container creation: failed: {e}")
    
@router.post("/delete_pump",dependencies =[Depends(validate_api_key)])
async def turn_off_pump_in_tank(pump_id:str,db:Session = Depends(get_db)):  
    # get container_id based on pump id
    try:
        repo = RepositoryContainersList(db)
        container_db_obj = repo.get_by_specific_attr(pump_id,'pump_id')
        container_id = container_db_obj.container_id
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Error during gathering data from RepositoryContainersList: {e}")
    
    try:
        #get container_id from table
        client = get_docker_client()
        container = client.containers.get(container_id)
        container.stop()
        container.remove()

    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Container delete: failed: {e}")

    db_status={'db_status': 'record not_changed','pump_id':None,'delete_time':None}
    try:
        #update db data about that container
        container_db_obj.pump_id= f'obsolete-{container_db_obj.pump_id}'
        container_db_obj.delete_time= datetime.datetime.now(datetime.timezone.utc)  
        db.commit()
        db.refresh(container_db_obj)
        db_status['db_status']="record changed"
        db_status['pump_id']=container_db_obj.pump_id
        db_status['delete_time']=container_db_obj.delete_time.isoformat()

    except Exception as e:
            raise HTTPException(status_code=400, detail=f"Error during gathering data from RepositoryContainersList: {e}")
    
    
    db_status['container_status']='deleted'
    return JSONResponse(status_code=200, content=db_status)


@router.post("/create_data",dependencies =[Depends(validate_api_key)])
async def create_historical_data(telemetry_request: TelemetryRequest,background_task:BackgroundTasks):  
    #we do not check if anything is really created or not
    try:
        telemetry = TelemetryRequest.model_validate(telemetry_request)

        background_task.add_task(run_generator,telemetry.model_dump())    

        return Response(status_code=200)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Telemetry_request: failed: {e}")
    
@router.get("/addpumpstypes")
def add_pumps_types(db:Session = Depends(get_db)):
    repo = RepositoryPumpModels(db)
    pumps_to_create = [['abba12','ab12','BBInc.','22.2'],
                       ['abba13','ab13','BBInc.','50.2'],
                       ['abba14','ab14','BBInc.','60.2'],
                       ['pump_m1','m12','BBInc.','75.10'],
                       ['pump_m2','mb12','BBInc.','90.0'],
                       ['pump_a1','a2','ABInc.','95.0'],
                       ['pump_a2','a2','ABInc.','100.19'],
                       ]
    
    for el in pumps_to_create:
        repo.add(Pump_models(model_full_name=el[0],
                        model_short=el[1],
                        producer=el[2],
                        price=el[3]))
    db.commit()
    return Response(status_code=200)

@router.get("/addtwodefaulttank")
def add_pumps_to_test_tanks_with_specification(db:Session = Depends(get_db)):
    repo_wt = RepositoryWaterTank(db)
    repo_p = RepositoryPumpModels(db)
    #get tank    
    t1_wt = repo_wt.get_by_specific_attr('t1','tank_tag')
    t1_pump = repo_p.get_by_specific_attr('ab14','model_short')
    device_id = uuid.uuid4().hex
    repo_p_in_wt = RepositoryPumpInWaterTanks(db)
    p_in_wt = Pumps_in_water_tanks(device_id=device_id,
                                   drop_date=datetime.datetime.now(),
                                   last_service_date = None,
                                   model_id = t1_pump.id,
                                   water_tank_id = t1_wt.id )
    repo_p_in_wt.add(p_in_wt)
    device_id2 = uuid.uuid4().hex
    t1_pump2 = repo_p.get_by_specific_attr('a2','model_short')
    p_in_wt2 = Pumps_in_water_tanks(device_id=device_id2,
                                   drop_date=datetime.datetime.now(),
                                   last_service_date = None,
                                   model_id = t1_pump2.id,
                                   water_tank_id = t1_wt.id )
    repo_p_in_wt.add(p_in_wt2)
    

     #get tank    
    t1_wt = repo_wt.get_by_specific_attr('t2','tank_tag')
    device_id3 = uuid.uuid4().hex
    repo_p_in_wt = RepositoryPumpInWaterTanks(db)
    p_in_wt3 = Pumps_in_water_tanks(device_id=device_id3,
                                   drop_date=datetime.datetime.now(),
                                   last_service_date = None,
                                   model_id = t1_pump.id,
                                   water_tank_id = t1_wt.id )
    repo_p_in_wt.add(p_in_wt3)
    db.commit()
    return Response(status_code=200)

@router.get("/showpumpsforwatertank/{tank_tag}")
def get_show_all_water_containers(tank_tag:str,db:Session = Depends(get_db)):
    repo_wt = RepositoryWaterTank(db)    
    t1_wt = repo_wt.get_by_specific_attr(tank_tag,'tank_tag')

    if t1_wt is None:
        raise HTTPException(status_code=404, detail="Tank doesnt exist")
    else:
        repo_p_in_wt = RepositoryPumpInWaterTanks(db)
        pumps = repo_p_in_wt.select_all_by_specific_attr(t1_wt.id,'water_tank_id').all()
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
