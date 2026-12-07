import asyncio
import logging
from contextlib import asynccontextmanager

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from .config import settings
from .logging_setup import setup_logging
from .state import State
from .sync import Syncer
from .marking import process_marking

setup_logging(settings.log_file_path)
logger = logging.getLogger(__name__)

state = State(settings.database_path)
syncer = Syncer(state)


@asynccontextmanager
async def lifespan(app: FastAPI):
    scheduler = AsyncIOScheduler()
    scheduler.add_job(
        syncer.run_once,
        "interval",
        seconds=settings.sync_interval_seconds,
        max_instances=1,
        coalesce=True,
        id="sync",
    )
    scheduler.start()
    logger.info(
        "Планировщик запущен, интервал %ds, batch=%d",
        settings.sync_interval_seconds,
        settings.batch_size,
    )

    # Немедленный первый проход, не дожидаясь 60-секундного тика.
    asyncio.create_task(syncer.run_once())

    try:
        yield
    finally:
        scheduler.shutdown(wait=False)
        logger.info("Планировщик остановлен")


app = FastAPI(title="WB Stock Sync", lifespan=lifespan)
templates = Jinja2Templates(directory="app/templates")


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    last = state.last_run()
    errors = state.errors_for_run(last["id"]) if last else []
    return templates.TemplateResponse(
        "index.html",
        {
            "request": request,
            "last": last,
            "errors": errors,
            "recent": state.recent_runs(20),
            "settings": settings,
        },
    )


@app.get("/healthz")
async def healthz():
    return {"ok": True}


@app.post("/run-now")
async def run_now():
    """Ручной запуск одного прохода — удобно для проверки."""
    await syncer.run_once()
    return {"ok": True}

@app.get("/api/status")
async def api_status():
    """JSON-снимок состояния для автообновления страницы и внешнего мониторинга."""
    last = state.last_run()
    errors = state.errors_for_run(last["id"]) if last else []
    return {
        "last": last,
        "errors": errors,
        "recent": state.recent_runs(20),
        "now": __import__("datetime").datetime.now(
            __import__("datetime").timezone.utc
        ).isoformat(timespec="seconds"),
    }
    
@app.post("/process-marking")
async def run_marking():
    """Ручной запуск обработки маркировки и сборки поставки."""
    report = await process_marking()
    return report