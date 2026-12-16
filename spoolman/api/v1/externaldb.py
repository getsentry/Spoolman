"""External database API."""

import logging
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from spoolman.externaldb import (
    ExternalFilament,
    ExternalMaterial,
    get_external_db_url,
    get_filaments_file,
    get_materials_file,
    search_filaments,
    sync,
)

router = APIRouter(
    prefix="/external",
    tags=["external"],
)


logger = logging.getLogger(__name__)


@router.get(
    "/filament",
    name="Get all external filaments",
    response_model_exclude_none=True,
    response_model=list[ExternalFilament],
)
async def filaments() -> FileResponse:
    """Get all external filaments."""
    return FileResponse(path=get_filaments_file(), media_type="application/json")


@router.get(
    "/filament/search",
    name="Search external filaments",
    response_model_exclude_none=True,
)
async def search_external_filaments(
    response: Response,
    query: Annotated[
        str,
        Query(
            description="Search query, matched word-by-word against manufacturer, name and material.",
            examples=["polymaker pla"],
        ),
    ],
    limit: Annotated[
        int,
        Query(ge=1, le=100, description="Maximum number of results to return."),
    ] = 20,
    offset: Annotated[
        int,
        Query(ge=0, description="Number of matches to skip, for paging through the results."),
    ] = 0,
) -> list[ExternalFilament]:
    """Search the external filament catalog.

    Filters server-side so clients don't have to download the entire catalog just to
    search it. The total number of matches is returned in the x-total-count header.
    """
    items, total = search_filaments(query, limit, offset)
    response.headers["x-total-count"] = str(total)
    return items


@router.get(
    "/material",
    name="Get all external materials",
    response_model_exclude_none=True,
    response_model=list[ExternalMaterial],
)
async def materials() -> FileResponse:
    """Get all external materials."""
    return FileResponse(path=get_materials_file(), media_type="application/json")


class SyncResult(BaseModel):
    filaments: int = Field(description="Number of filaments synced from the external database.", examples=[6512])
    materials: int = Field(description="Number of materials synced from the external database.", examples=[48])


@router.post(
    "/sync",
    name="Sync the external database",
    description=(
        "Download the latest filaments and materials from the external database now, "
        "instead of waiting for the next scheduled sync."
    ),
)
async def sync_now() -> SyncResult:
    """Sync the external database now."""
    if len(get_external_db_url().strip()) == 0:
        raise HTTPException(status_code=400, detail="No external database is configured. Set EXTERNAL_DB_URL.")
    filaments, materials = await sync()
    return SyncResult(filaments=filaments, materials=materials)
