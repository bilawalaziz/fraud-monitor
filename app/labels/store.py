from enum import StrEnum
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.contracts.review import Label
from app.db.models import ReviewLabel


class SaveOutcome(StrEnum):
    STORED = "stored"
    DUPLICATE = "duplicate"
    CONFLICT = "conflict"


def _row(label: Label) -> dict[str, Any]:
    return label.model_dump(mode="python")


async def save_label(sessions: async_sessionmaker[AsyncSession], label: Label) -> SaveOutcome:
    """Insert once per review id and commit; a repeat must match what is stored."""
    row = _row(label)
    async with sessions() as session:
        inserted = await session.scalar(
            insert(ReviewLabel)
            .values(**row)
            .on_conflict_do_nothing(index_elements=[ReviewLabel.review_id])
            .returning(ReviewLabel.review_id)
        )
        await session.commit()
        if inserted is not None:
            return SaveOutcome.STORED
        stored = await session.scalar(
            select(ReviewLabel).where(ReviewLabel.review_id == label.review_id)
        )
    if stored is None:
        return SaveOutcome.CONFLICT
    same = all(getattr(stored, name) == value for name, value in row.items())
    return SaveOutcome.DUPLICATE if same else SaveOutcome.CONFLICT
