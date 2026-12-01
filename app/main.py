from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

from app.api.routes import router as api_router
from app.config import settings
from app.database import async_session_factory, init_db
from app.services.worker import ReconciliationWorker

TEMPLATE_PATH = Path(__file__).resolve().parent / "templates" / "index.html"


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Initialize database tables and manage the background worker lifecycle."""
    await init_db()
    worker = ReconciliationWorker(
        session_factory=async_session_factory,
        concurrency=settings.worker_concurrency,
        chunk_size=settings.chunk_size,
    )
    app.state.worker = worker
    await worker.start()
    try:
        yield
    finally:
        await worker.stop()


app = FastAPI(
    title=settings.app_name,
    version="0.1.0",
    description="Async Transaction & Invoice Reconciliation Engine",
    lifespan=lifespan,
)

app.include_router(api_router)


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
async def console_ui() -> HTMLResponse:
    """Serve the interactive single-page Reconciliation Console."""
    return HTMLResponse(content=TEMPLATE_PATH.read_text(encoding="utf-8"))
