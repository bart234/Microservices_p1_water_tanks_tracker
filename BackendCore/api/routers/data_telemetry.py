from fastapi import APIRouter,Depends
from BackendCore.infrastructure.database import get_db
from sqlalchemy.orm import Session
from sqlalchemy import text


router = APIRouter(prefix="/telemetry_data",tags=['telemetry_data'])

@router.get("/showalltanks")
async def get_show_all_water_containers(db:Session = Depends(get_db)):
    result =await db.execute(text("Select * from raw.raw_telemetry"))
    return result.mappings().all()