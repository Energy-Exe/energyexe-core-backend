"""add scada_signal_seen: what each person has seen on Predictive Signals (EPR-241)

One row per (user, farm, asset, signal record key) with the status the signal had when the person last looked, so
the page can say which signals are new or changed for them. App-authored and written only by the API: an ordinary
public table, like scada_finding_action. New table only; nothing existing is touched.

Revision ID: b4e7d2a9c613
Revises: f2c9a7d41e05
Create Date: 2027-01-01
"""

import sqlalchemy as sa

from alembic import op

revision = "b4e7d2a9c613"
down_revision = "f2c9a7d41e05"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "scada_signal_seen",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("user_id", sa.Integer(), nullable=False),
        sa.Column("farm", sa.String(length=64), nullable=False),
        sa.Column("asset_code", sa.String(length=16), nullable=False),
        sa.Column("record_key", sa.String(length=200), nullable=False),
        sa.Column("status", sa.String(length=48), nullable=True),
        sa.Column("seen_at", sa.DateTime(), nullable=False),
        sa.ForeignKeyConstraint(["user_id"], ["users.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        # also the index every read uses: (user_id, farm, asset_code) is its leading part
        sa.UniqueConstraint(
            "user_id", "farm", "asset_code", "record_key", name="uq_scada_signal_seen_key"
        ),
    )


def downgrade() -> None:
    op.drop_table("scada_signal_seen")
