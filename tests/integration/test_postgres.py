import asyncio

import pytest
from httpx import ASGITransport, AsyncClient

from app.main import app


@pytest.mark.integration
@pytest.mark.asyncio
async def test_readiness_with_db(postgres_container):
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await asyncio.sleep(5)
        response = await client.get("/ready")
        print(f"response: {response.json()}")
        assert response.json()["db"]


