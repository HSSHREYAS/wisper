"""FastAPI Application Entry Point for MatsyaMitra API."""

from __future__ import annotations

import logging
import os
import threading
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from analytics.api.routes import get_engine, router as api_v1_router
from analytics.persistence.database import create_tables
from analytics.persistence.models import IncoisAdvisory, RiskResult, SamplingLocation
from analytics.scheduler import start_scheduler, stop_scheduler
from analytics.voice.routes import router as voice_router

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("matsyamitra_api")

_STATIC_INDEX = Path(__file__).resolve().parent / "static" / "index.html"

_CANONICAL_LOCATIONS = [
    ("KARN_001", "Karwar", 14.602642, 73.152614),
    ("KARN_002", "Kundapura", 13.714424, 74.206417),
    ("KARN_003", "Kumta", 14.252099, 73.284125),
    ("KARN_004", "Ankola", 14.576383, 73.371932),
    ("KARN_005", "Someshwara", 12.656436, 74.245355),
    ("KARN_006", "Bhatkal Deep Sea", 13.876570, 73.098200),
    ("KARN_007", "Malpe Offshore", 13.628876, 74.066202),
    ("KARN_008", "Maravanthe", 13.697208, 74.292278),
    ("KARN_009", "Baindur", 13.841149, 73.600926),
    ("KARN_010", "Kundapura Coast", 13.701877, 74.189533),
    ("KARN_011", "Gangolli", 13.642529, 74.507275),
    ("KARN_012", "Shiroor", 13.819599, 74.118591),
    ("KARN_013", "Gokarna", 14.444009, 73.421502),
    ("KARN_014", "Mangalore Deep Sea", 12.360216, 73.587784),
    ("KARN_015", "Surathkal", 12.904593, 73.898817),
    ("KARN_016", "Honnavar", 14.288519, 73.698840),
    ("KARN_017", "Belekeri", 14.437228, 73.948746),
    ("KARN_018", "Malpe", 13.343755, 74.666625),
    ("KARN_019", "Bhatkal Offshore", 13.722979, 73.496794),
    ("KARN_020", "Murudeshwar", 14.117504, 73.262162),
    ("KARN_021", "Netrani Deep Sea", 13.762229, 73.216743),
    ("KARN_022", "Kaup", 13.522264, 73.478449),
    ("KARN_023", "Ullal Offshore", 12.397850, 73.472452),
    ("KARN_024", "Manki", 13.763693, 73.448016),
    ("KARN_025", "Mangalore", 12.896538, 74.719480),
]


def _bootstrap_database_and_live_data() -> None:
    """Ensure tables and 25 canonical stations exist, then trigger live Open-Meteo sync if empty."""
    try:
        engine = get_engine()
        create_tables(engine)
        needs_sync = False
        needs_incois = False
        with Session(engine) as session:
            loc_count = session.scalar(select(func.count()).select_from(SamplingLocation)) or 0
            if loc_count == 0:
                logger.info("Seeding 25 canonical Karnataka coastal stations...")
                for loc_id, city, lat, lon in _CANONICAL_LOCATIONS:
                    session.add(
                        SamplingLocation(
                            location_id=loc_id,
                            city_name=city,
                            latitude=lat,
                            longitude=lon,
                            is_active=True,
                        )
                    )
                session.commit()
                needs_sync = True
                needs_incois = True
            else:
                risk_count = session.scalar(select(func.count()).select_from(RiskResult)) or 0
                if risk_count == 0:
                    needs_sync = True
                incois_count = session.scalar(select(func.count()).select_from(IncoisAdvisory)) or 0
                if incois_count == 0:
                    needs_incois = True

        if needs_sync or needs_incois:
            def _bg_sync() -> None:
                if needs_sync:
                    try:
                        from analytics.live_open_meteo_pipeline import main as run_open_meteo
                        logger.info("Running initial Open-Meteo marine telemetry & PFZ sync...")
                        run_open_meteo()
                    except Exception as exc:
                        logger.warning("Initial Open-Meteo sync skipped or failed: %s", exc)
                if needs_incois:
                    try:
                        from analytics.incois_scheduler import run_scrape_job
                        logger.info("Running initial INCOIS advisory sync...")
                        run_scrape_job()
                    except Exception as exc:
                        logger.warning("Initial INCOIS sync skipped or failed: %s", exc)

            threading.Thread(target=_bg_sync, daemon=True, name="initial-open-meteo-sync").start()
    except Exception as exc:
        logger.warning("Database bootstrap failed: %s", exc)


@asynccontextmanager
async def lifespan(app: FastAPI):
    _bootstrap_database_and_live_data()

    # Start APScheduler on server startup if enabled
    if os.getenv("ENABLE_BACKGROUND_SCHEDULER", "true").lower() == "true":
        try:
            start_scheduler()
        except Exception as exc:
            logger.warning("Failed to start scheduler: %s", exc)
    yield
    # Stop APScheduler on server shutdown
    try:
        stop_scheduler()
    except Exception as exc:
        logger.warning("Failed to stop scheduler: %s", exc)


app = FastAPI(
    title="MatsyaMitra",
    description="Coastal Decision Support, 4-Leg Tactical Fairway Routing & Grounded Kannada Voice Assistant for Artisanal Fishers",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

# Enable CORS for mobile emulator, localhost, and web clients
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(api_v1_router)
app.include_router(voice_router)


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
def serve_web_app():
    """Serve the interactive MatsyaMitra Web Dashboard."""
    if _STATIC_INDEX.exists():
        return HTMLResponse(content=_STATIC_INDEX.read_text(encoding="utf-8"))
    return JSONResponse(
        {
            "app": "MatsyaMitra API",
            "version": "1.0.0",
            "docs": "/docs",
            "health": "/api/v1/health",
        }
    )
