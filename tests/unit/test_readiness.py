from unittest.mock import AsyncMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

from app.main import app


@pytest.mark.asyncio
async def test_readiness_kafka_unhealthy():
    with patch("app.main.consumer_manager.health", new_callable=AsyncMock) as mock_health:
        mock_health.return_value = False
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/ready")
            assert response.status_code == 503
            assert not response.json()["kafka"]
