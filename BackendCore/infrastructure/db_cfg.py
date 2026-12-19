from sqlalchemy import create_engine
from BackendCore.settings.db_setting import DATABASE_URL
from sqlalchemy.ext.asyncio import create_async_engine

if "None" in DATABASE_URL:
    print(f"---DB conn_str: {DATABASE_URL}")    
    raise RuntimeError("DB connection string contains None fields; credentials were not loaded.")
try:
    #for async driver
    DATABASE_URL_ASYNC = DATABASE_URL.replace('postgresql:','postgresql+asyncpg:')
    engine = create_async_engine(DATABASE_URL_ASYNC, echo=True)
except Exception as e:
    raise RuntimeError(f"Log ERROR: create_engine failed, check DB conenction string.ERROR: {e}")
