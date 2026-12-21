from fastapi import Request

#session is created inlifespan and added to properties of app itself
async def get_db(request: Request):
    session_factory = request.app.state.session_factory

    async with session_factory() as session:
        yield session

