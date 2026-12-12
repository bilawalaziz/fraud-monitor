from enum import StrEnum
from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.contracts.review import Label
from app.db.models import ReviewLabel, ReviewLabelVersion

# What a correction changes; everything else describes the case and must match.
VERSION_FIELDS = ("label_version", "verdict", "analyst", "labelled_at")


class SaveOutcome(StrEnum):
    STORED = "stored"
    DUPLICATE = "duplicate"
    CONFLICT = "conflict"


def _row(label: Label) -> dict[str, Any]:
    return label.model_dump(mode="python")


def _matches(stored: Any, row: dict[str, Any], fields: Any) -> bool:
    return all(getattr(stored, name) == row[name] for name in fields)


async def save_label(sessions: async_sessionmaker[AsyncSession], label: Label) -> SaveOutcome:
    """Keep each label version once and the highest as the review's label, in any arrival order.

    A repeated version must match what is stored, and every version must describe the same case.
    """
    row = _row(label)
    case_fields = [name for name in row if name not in VERSION_FIELDS]
    async with sessions() as session:
        current = await session.get(ReviewLabel, label.review_id)
        if current is not None and not _matches(current, row, case_fields):
            return SaveOutcome.CONFLICT
        inserted = await session.scalar(
            insert(ReviewLabelVersion)
            .values(review_id=label.review_id, **{name: row[name] for name in VERSION_FIELDS})
            .on_conflict_do_nothing()
            .returning(ReviewLabelVersion.review_id)
        )
        if inserted is None:
            stored = await session.get(ReviewLabelVersion, (label.review_id, label.label_version))
            same = stored is not None and _matches(stored, row, VERSION_FIELDS)
            return SaveOutcome.DUPLICATE if same else SaveOutcome.CONFLICT
        latest = insert(ReviewLabel).values(**row)
        await session.execute(
            latest.on_conflict_do_update(
                index_elements=[ReviewLabel.review_id],
                set_={name: latest.excluded[name] for name in VERSION_FIELDS},
                where=ReviewLabel.label_version < latest.excluded.label_version,
            )
        )
        await session.commit()
    return SaveOutcome.STORED
