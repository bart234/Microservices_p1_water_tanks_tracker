from fastapi.security import APIKeyHeader
from fastapi import HTTPException,Security,status
from BackendCore.settings.get_api_key import EXPECTED_API_KEY
from BackendCore.db_access_layer.db_mid_layer import SQLAlchemyRepository
import hmac
import docker,socket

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



async def switch_specific_attr(repo:SQLAlchemyRepository,tank_tag:str,attr_name: str) ->dict[str,int]:
    ''' switch between 1/0 0/1
    return: {'tank_tag':tank_tag,'old_value':curr_value,'next_value':next_val}'''
    curr_value =await repo.get_specific_attr(tank_tag,attr_name)
    if curr_value is None:
            return None
    next_val = 0 if curr_value == 1 else 1
    await repo.update(tank_tag,attr_name,next_val)
    #repo.session.commit()
    return {'tank_tag':tank_tag,'old_value':curr_value,'next_value':next_val}