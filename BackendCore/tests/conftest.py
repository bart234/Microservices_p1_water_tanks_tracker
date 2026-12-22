import pytest_asyncio
from BackendCore.main import prepare_app
from BackendCore.models.models_data_base_structures.tab_water_structure import db_TanksFeatures,db_WaterTanks
from httpx import AsyncClient, ASGITransport
from asgi_lifespan import LifespanManager
from BackendCore.api.function_for_routers import validate_api_key


@pytest_asyncio.fixture
async def asgi_app():
    ''' getting asgi_app from context manager
        db session as context manager: consiled in app.state.session_factory
        fast api session as context manager: have to be run with asyncclient
    '''
    app_for_test_asgi = prepare_app("sqlite+aiosqlite:///:memory:",
                        enable_kafka=False,
                        test_engine=True)

    app_for_test_asgi.dependency_overrides[validate_api_key] = lambda: "test-api-key"

    async with LifespanManager(app_for_test_asgi):
        yield app_for_test_asgi

    app_for_test_asgi.dependency_overrides.clear()

@pytest_asyncio.fixture
async def asgi_get_db_session(asgi_app):
    ''' get_db for tests
    '''
    session_factory = asgi_app.state.session_factory
    async with session_factory() as session:
        yield session

@pytest_asyncio.fixture
async def asgi_fast_api_client(asgi_app):    
    ''' for async requests 
    '''
    async with AsyncClient(transport=ASGITransport(app=asgi_app),base_url="http://test",) as client_:
        yield client_



@pytest_asyncio.fixture()
async def add_dummy_wt_to_db(asgi_get_db_session):
    test_tank_id = 'test_tank_fixtures'
    tank = db_WaterTanks(tank_tag=test_tank_id,
                    name='my_test_tank',
                    capacity=10,
                    owner='admin')
    asgi_get_db_session.add(tank)
    await asgi_get_db_session.commit()

    test_tank_id = 'test_tank_fixtures_2nd'
    tank = db_WaterTanks(tank_tag=test_tank_id,
                    name='my_test_tank_2nd',
                    capacity=2234,
                    owner='admin')
    asgi_get_db_session.add(tank)
    await asgi_get_db_session.commit()

@pytest_asyncio.fixture()
async def add_dummy_wtf_to_db(asgi_get_db_session):
    test_tank_id = 'test_tank_fixtures'
    wtf = db_TanksFeatures(
                    tank_tag=test_tank_id,
                    autofill_service=1,
                    sms_service=1,
                    email_service=1,
                    logger_service=1,
                    water_tank_power=1,
                    valve_status=1,
                    details_sms_service_contact='yes1',
                    details_email_service_contact='yes1')
    asgi_get_db_session.add(wtf)
    await asgi_get_db_session.commit()

    test_tank_id = 'test_tank_fixtures_2nd'
    wtf2 = db_TanksFeatures(
                    tank_tag=test_tank_id,
                    autofill_service=1,
                    sms_service=1,
                    email_service=1,
                    logger_service=1,
                    water_tank_power=0,
                    valve_status=0,
                    details_sms_service_contact='yes2',
                    details_email_service_contact='yes2')
    asgi_get_db_session.add(wtf2)
    await asgi_get_db_session.commit()