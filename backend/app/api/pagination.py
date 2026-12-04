"""Shared server-side pagination response model and PG16 query helper."""

from __future__ import annotations

import math
from typing import Any, Generic, TypeVar

from pydantic import BaseModel
from sqlalchemy import Select, func, select
from sqlalchemy.ext.asyncio import AsyncSession

T = TypeVar("T")


class PaginatedResponse(BaseModel, Generic[T]):
    items: list[T]
    total: int
    page: int
    page_size: int
    total_pages: int


async def paginate_query(
    session: AsyncSession,
    stmt: Select[Any],
    *,
    page: int,
    page_size: int,
) -> tuple[list[Any], int, int]:
    """Execute SQL-level COUNT(*) + OFFSET/LIMIT on PG16 without loading full result sets."""
    count_stmt = select(func.count()).select_from(stmt.order_by(None).subquery())
    total = int((await session.execute(count_stmt)).scalar_one())
    total_pages = max(1, math.ceil(total / page_size)) if total > 0 else 0
    offset = (page - 1) * page_size
    rows = (await session.execute(stmt.offset(offset).limit(page_size))).scalars().all()
    return list(rows), total, total_pages
