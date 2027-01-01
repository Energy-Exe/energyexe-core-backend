"""What one person has already seen on the Predictive Signals page (EPR-241).

One row per (user, farm, asset, signal): the signal's own record key (``scada.opportunity_record.record_key`` of a
condition record, stable across publications, unlike the register ``id``) and the status it had when the person
last looked. The page calls a signal *new* when the person has no row for it and *changed* when its status today
reads differently from the stored one.

A first visit lists nothing as new: the page records everything that is there. So that a farm with no signals at
all still counts as visited, that first write also stores one marker row with an empty record key
(``VISIT_MARKER``); a pipeline key is never empty.

App-authored state written only by the API, so it is an ordinary public table (as ``scada_finding_action``), and it
belongs to a person: a delete of the user removes their rows.
"""

from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import DateTime, ForeignKey, Integer, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base

# The record key of the row that says "this person has opened this farm's signals before".
VISIT_MARKER = ""


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class ScadaSignalSeen(Base):
    __tablename__ = "scada_signal_seen"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    farm: Mapped[str] = mapped_column(String(64), nullable=False)
    asset_code: Mapped[str] = mapped_column(String(16), nullable=False)
    record_key: Mapped[str] = mapped_column(String(200), nullable=False)
    # The pipeline's status word at the time (RISING, HIGH_VS_FLEET, ...); null where the record carries none.
    status: Mapped[Optional[str]] = mapped_column(String(48), nullable=True)
    seen_at: Mapped[datetime] = mapped_column(DateTime, default=_utcnow, nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "user_id", "farm", "asset_code", "record_key", name="uq_scada_signal_seen_key"
        ),
    )

    def __repr__(self) -> str:
        return (
            f"<ScadaSignalSeen(user_id={self.user_id}, farm='{self.farm}', "
            f"asset_code='{self.asset_code}', record_key='{self.record_key}', status='{self.status}')>"
        )
