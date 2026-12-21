from fastapi.testclient import TestClient

import pytest,pytest_asyncio
from BackendCore.main import prepare_app
from BackendCore.models.models_data_base_structures.tab_water_structure import db_TanksFeatures,db_WaterTanks
from httpx import AsyncClient, ASGITransport
from asgi_lifespan import LifespanManager
from BackendCore.api.function_for_routers import validate_api_key
# # from BackendCore.api.routers import tank_path   #router import PROD get_db
# from fastapi import FastAPI
# # from BackendCore.infrastructure.db_cfg import Base
# #from BackendCore.infrastructure.database import get_db
# # from sqlalchemy.orm import sessionmaker
# # from sqlalchemy import create_engine
# from sqlalchemy.pool import StaticPool



@pytest.fixture
def client():
    '''for getting app instance with all setting 
    '''
    app_for_test = prepare_app("sqlite+aiosqlite:///:memory:",
                           enable_kafka=False,
                           test_engine=True)
    with TestClient(app_for_test) as c:
        yield c

   
@pytest_asyncio.fixture
async def session_db(client):
    ''' for getting db session from app parameters
    '''
    session_factory = client.app.state.session_factory
    async with session_factory() as session:
        yield session

@pytest_asyncio.fixture
async def asgi_client():    
    ''' for async requests 
    '''
    app_for_test_asgi = prepare_app("sqlite+aiosqlite:///:memory:",
                        enable_kafka=False,
                        test_engine=True)

    app_for_test_asgi.dependency_overrides[validate_api_key] = lambda: "test-api-key"
    
    #response = await client.post("/api/telemetrydata/", json=get_data_from_generator())
    async with LifespanManager(app_for_test_asgi) as manager:
        async with AsyncClient(transport=ASGITransport(app=manager.app),base_url="http://test",) as client_:
            yield client_

    app_for_test_asgi.dependency_overrides.clear()

@pytest_asyncio.fixture()
async def add_dummy_wt_to_db(session_db):
    test_tank_id = 'test_tank_fixtures'
    tank = db_WaterTanks(tank_tag=test_tank_id,
                    name='my_test_tank',
                    capacity=10,
                    owner='admin',
                    status=0,
                    valve_status=0)
    session_db.add(tank)
    await session_db.commit()
    # test_tank_id = 'test_tank_fixtures_2nd'
    # tank = db_WaterTanks(tank_tag=test_tank_id,
    #                 name='my_test_tank_2nd',
    #                 capacity=2234,
    #                 owner='admin',
    #                 status=0,
    #                 valve_status=0)
    # session_db.add(tank)
    # session_db.commit()
    # test_tank_id = 'test_tank_fixtures_3rd'
    # tank = db_WaterTanks(tank_tag=test_tank_id,
    #                 name='my_test_tank_2nd',
    #                 capacity=2234,
    #                 owner='admin',
    #                 status=0,
    #                 valve_status=0)
    # session_db.add(tank)
    # session_db.commit()


# # @pytest.fixture
# # def data_for_test_created_by_api(session_client_with_db):    
# #     #default tank for tests, and it will return it
# #     response = session_client_with_db.post("/tank/create/",
# #                         headers={},
# #                         json={'tank_tag':"test_tank1",'name':'name1','capacity':10,'owner':'bob','status':0}
# #                         )
# #     assert response.status_code == 200
# # #     return response.json()

# @pytest.fixture()
# def add_dummy_wtf_to_db(session_db):
#     test_tank_id = 'test_tank_fixtures'
#     wtf = db_TanksFeatures(tank_tag=test_tank_id,
#                     autofill_service=0,
#                     sms_service=0,
#                     logger_service=0)
#     session_db.add(wtf)
#     session_db.commit()

#     test_tank_id = 'test_tank_fixtures_2nd'
#     wtf2 = db_TanksFeatures(tank_tag=test_tank_id,
#                     autofill_service=0,
#                     sms_service=0,
#                     logger_service=0)
#     session_db.add(wtf2)
#     session_db.commit()

#     test_tank_id = 'test_tank_fixtures_3rd'
#     wtf3 = db_TanksFeatures(tank_tag=test_tank_id,
#                     autofill_service=0,
#                     sms_service=0,
#                     logger_service=0)
#     session_db.add(wtf3)
#     session_db.commit()