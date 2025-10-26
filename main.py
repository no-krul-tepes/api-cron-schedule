"""
FastAPI приложение для парсинга расписания с периодическими задачами.
Использует APScheduler для фоновых cron-задач и предоставляет API для ручного парсинга.
"""

import os
from contextlib import asynccontextmanager
from datetime import datetime, time
from typing import Optional

import structlog
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

load_dotenv()

# Используем публичный API из __init__
from schedule_parser import (
    configure_logging,
    get_config,
    get_database,
    parse_groups_batch,
)

logger = structlog.get_logger()

# Конфигурация из .env
WORKERS_COUNT = int(os.getenv("WORKERS_COUNT", "2"))
PARSE_ON_STARTUP = os.getenv("PARSE_ON_STARTUP", "true").lower() == "true"
DAY_INTERVAL_HOURS = int(os.getenv("DAY_INTERVAL_HOURS", "2"))
NIGHT_INTERVAL_HOURS = int(os.getenv("NIGHT_INTERVAL_HOURS", "4"))
TIMEZONE = os.getenv("TIMEZONE", "Asia/Irkutsk")

# Глобальный scheduler
scheduler: Optional[AsyncIOScheduler] = None
startup_parse_completed = False


# === Pydantic модели для API ===


class ParseResult(BaseModel):
    """Результат парсинга группы."""

    group_id: int
    status: bool
    lessons_added: int = 0
    lessons_updated: int = 0
    lessons_deleted: int = 0
    errors: Optional[list[str]] = None
    duration_seconds: float = 0


class CronStatus(BaseModel):
    """Статус cron-задачи."""

    scheduler_running: bool
    next_run: Optional[str] = None
    jobs: list[dict] = []
    jobs_count: int = 0
    config: dict = {}


class BatchParseStats(BaseModel):
    """Статистика пакетного парсинга."""

    status: str
    duration_seconds: float
    total_groups: int
    successful: int
    failed: int
    lessons_added: int
    lessons_updated: int
    lessons_deleted: int
    timestamp: str
    is_night_time: bool


# === Основные функции парсинга ===


async def get_active_groups() -> list[int]:
    """
    Получить список уникальных активных групп, на которые подписаны чаты.

    Returns:
        Список уникальных ID групп
    """
    db = await get_database()

    query = """
        SELECT DISTINCT g.groupid
        FROM public."Group" g
        INNER JOIN public.chat c ON c.groupid = g.groupid
        WHERE g.isactive = true
        ORDER BY g.groupid
    """

    try:
        logger.debug("fetching_active_groups")
        rows = await db.fetch(query)
        group_ids = [row["groupid"] for row in rows]

        logger.info(
            "active_groups_retrieved",
            total_groups=len(group_ids),
            sample_groups=group_ids[:20] if len(group_ids) > 20 else group_ids,
        )

        return group_ids

    except Exception as e:
        logger.error(
            "failed_to_get_active_groups",
            error=str(e),
            error_type=type(e).__name__,
            exc_info=True,
        )
        return []


def is_night_time() -> bool:
    """
    Определить, является ли текущее время ночным (22:00 - 07:00).

    Returns:
        True если ночное время, False иначе
    """
    current_time = datetime.now().time()
    night_start = time(22, 0)  # 22:00
    night_end = time(7, 0)  # 07:00

    return current_time >= night_start or current_time < night_end


async def run_schedule_parsing(is_startup: bool = False) -> dict:
    """
    Основная функция для периодического парсинга расписания всех активных групп.

    Args:
        is_startup: Флаг запуска при старте приложения

    Returns:
        Словарь со статистикой парсинга
    """
    start_time = datetime.now()
    is_night = is_night_time()

    logger.info(
        "cron_parsing_started",
        timestamp=start_time.isoformat(),
        is_night_time=is_night,
        is_startup_parse=is_startup,
        trigger_type="startup" if is_startup else "scheduled",
    )

    try:
        # Получаем список активных групп
        group_ids = await get_active_groups()

        if not group_ids:
            logger.warning(
                "no_active_groups_found",
                is_startup_parse=is_startup,
            )
            return {
                "status": "warning",
                "message": "No active groups found",
                "total_groups": 0,
            }

        logger.info(
            "batch_parsing_started",
            total_groups=len(group_ids),
            is_startup_parse=is_startup,
        )

        # Парсим расписание для всех групп
        results = await parse_groups_batch(group_ids)

        # Собираем статистику
        successful = sum(1 for r in results if r.status)
        failed = sum(1 for r in results if not r.status)
        total_added = sum(r.lessons_added or 0 for r in results)
        total_updated = sum(r.lessons_updated or 0 for r in results)
        total_deleted = sum(r.lessons_deleted or 0 for r in results)

        duration = (datetime.now() - start_time).total_seconds()

        logger.info(
            "cron_parsing_completed",
            duration_seconds=round(duration, 2),
            total_groups=len(group_ids),
            successful=successful,
            failed=failed,
            lessons_added=total_added,
            lessons_updated=total_updated,
            lessons_deleted=total_deleted,
            is_night_time=is_night,
            is_startup_parse=is_startup,
            success_rate=round(successful / len(group_ids) * 100, 2) if group_ids else 0,
        )

        # Логируем неудачные парсинги с деталями
        if failed > 0:
            failed_groups = [
                {"group_id": r.group_id, "errors": r.errors}
                for r in results
                if not r.status
            ]
            logger.warning(
                "cron_parsing_failures",
                failed_count=failed,
                success_count=successful,
                failed_groups=failed_groups[:10],  # Первые 10 для экономии места
                total_failed_groups=len(failed_groups),
            )

        # Логируем успешные парсинги с изменениями
        if total_added > 0 or total_updated > 0 or total_deleted > 0:
            logger.info(
                "cron_parsing_changes_detected",
                lessons_added=total_added,
                lessons_updated=total_updated,
                lessons_deleted=total_deleted,
                total_changes=total_added + total_updated + total_deleted,
            )

        return {
            "status": "success",
            "duration_seconds": round(duration, 2),
            "total_groups": len(group_ids),
            "successful": successful,
            "failed": failed,
            "lessons_added": total_added,
            "lessons_updated": total_updated,
            "lessons_deleted": total_deleted,
            "timestamp": start_time.isoformat(),
            "is_night_time": is_night,
        }

    except Exception as e:
        duration = (datetime.now() - start_time).total_seconds()
        logger.error(
            "cron_parsing_failed",
            error=str(e),
            error_type=type(e).__name__,
            duration_seconds=round(duration, 2),
            is_startup_parse=is_startup,
            exc_info=True,
        )
        return {
            "status": "error",
            "error": str(e),
            "error_type": type(e).__name__,
            "duration_seconds": round(duration, 2),
        }


# === Lifespan для управления scheduler ===


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Управление жизненным циклом приложения.
    Запускает и останавливает APScheduler.
    """
    global scheduler, startup_parse_completed

    # Настраиваем логирование
    config = get_config()
    configure_logging(config.log_level)

    logger.info(
        "fastapi_app_starting",
        workers_count=WORKERS_COUNT,
        parse_on_startup=PARSE_ON_STARTUP,
        day_interval=DAY_INTERVAL_HOURS,
        night_interval=NIGHT_INTERVAL_HOURS,
        timezone=TIMEZONE,
    )

    # Выполняем парсинг при старте, если включено
    if PARSE_ON_STARTUP and not startup_parse_completed:
        logger.info("startup_parsing_initiated", reason="compensate_downtime")
        try:
            startup_result = await run_schedule_parsing(is_startup=True)
            startup_parse_completed = True
            logger.info(
                "startup_parsing_completed",
                result=startup_result,
            )
        except Exception as e:
            logger.error(
                "startup_parsing_failed",
                error=str(e),
                error_type=type(e).__name__,
                exc_info=True,
            )
    else:
        logger.info(
            "startup_parsing_skipped",
            parse_on_startup=PARSE_ON_STARTUP,
            already_completed=startup_parse_completed,
        )

    # Создаем и запускаем scheduler
    scheduler = AsyncIOScheduler(timezone=TIMEZONE)

    # Генерируем расписание для дневного парсинга
    day_hours = f"6-22/{DAY_INTERVAL_HOURS}"
    logger.debug("configuring_day_schedule", hours=day_hours)

    # Дневное расписание
    scheduler.add_job(
        run_schedule_parsing,
        CronTrigger(hour=day_hours, minute=0, timezone=TIMEZONE),
        id="day_parsing",
        name=f"Day Schedule Parsing (every {DAY_INTERVAL_HOURS}h)",
        replace_existing=True,
    )

    # Ночное расписание - генерируем часы
    night_hours = ",".join(
        str(h) for h in range(0, 6, NIGHT_INTERVAL_HOURS) if h < 6
    )
    if night_hours:
        logger.debug("configuring_night_schedule", hours=night_hours)
        scheduler.add_job(
            run_schedule_parsing,
            CronTrigger(hour=night_hours, minute=0, timezone=TIMEZONE),
            id="night_parsing",
            name=f"Night Schedule Parsing (every {NIGHT_INTERVAL_HOURS}h)",
            replace_existing=True,
        )

    scheduler.start()

    jobs = scheduler.get_jobs()
    next_runs = [(job.name, job.next_run_time) for job in jobs if job.next_run_time]

    logger.info(
        "apscheduler_started",
        jobs_count=len(jobs),
        job_names=[job.name for job in jobs],
        next_runs=[(name, dt.isoformat()) for name, dt in next_runs],
    )

    yield

    # Останавливаем scheduler при завершении
    if scheduler:
        logger.info("apscheduler_shutting_down")
        scheduler.shutdown(wait=True)
        logger.info("apscheduler_stopped")


# === FastAPI приложение ===

app = FastAPI(
    title="Schedule Parser API",
    description="API для парсинга расписания занятий с автоматическим обновлением",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/", response_class=JSONResponse)
async def root():
    """Корневой эндпоинт с информацией об API."""
    logger.debug("root_endpoint_accessed")
    return {
        "service": "Schedule Parser API",
        "version": "1.0.0",
        "config": {
            "workers": WORKERS_COUNT,
            "parse_on_startup": PARSE_ON_STARTUP,
            "day_interval_hours": DAY_INTERVAL_HOURS,
            "night_interval_hours": NIGHT_INTERVAL_HOURS,
            "timezone": TIMEZONE,
        },
        "endpoints": {
            "parse_group": "/parse?group_id={id}",
            "status": "/status",
            "health": "/health",
        },
    }


@app.get("/health", response_class=JSONResponse)
async def health_check():
    """Проверка здоровья сервиса."""
    logger.debug("health_check_initiated")

    try:
        db_start = datetime.now()
        db = await get_database()
        # Простой запрос для проверки подключения к БД
        await db.fetchval("SELECT 1")
        db_duration = (datetime.now() - db_start).total_seconds()

        scheduler_status = scheduler.running if scheduler else False

        logger.info(
            "health_check_passed",
            database_latency_ms=round(db_duration * 1000, 2),
            scheduler_running=scheduler_status,
        )

        return {
            "status": "healthy",
            "database": "connected",
            "database_latency_ms": round(db_duration * 1000, 2),
            "scheduler": "running" if scheduler_status else "stopped",
            "timestamp": datetime.now().isoformat(),
        }
    except Exception as e:
        logger.error(
            "health_check_failed",
            error=str(e),
            error_type=type(e).__name__,
            exc_info=True,
        )
        raise HTTPException(
            status_code=503,
            detail={
                "status": "unhealthy",
                "error": str(e),
                "error_type": type(e).__name__,
            },
        )


@app.get("/status", response_model=CronStatus)
async def get_status():
    """
    Получить статус cron-задачи и расписания.

    Returns:
        Информация о состоянии scheduler и следующем запуске
    """
    logger.debug("status_endpoint_accessed")

    if not scheduler:
        logger.warning("status_check_scheduler_not_found")
        return CronStatus(
            scheduler_running=False,
            next_run=None,
            jobs=[],
            jobs_count=0,
            config={},
        )

    jobs = scheduler.get_jobs()
    jobs_info = [
        {
            "id": job.id,
            "name": job.name,
            "next_run": job.next_run_time.isoformat() if job.next_run_time else None,
            "trigger": str(job.trigger),
        }
        for job in jobs
    ]

    next_runs = [job.next_run_time for job in jobs if job.next_run_time]

    logger.debug(
        "status_retrieved",
        jobs_count=len(jobs),
        scheduler_running=scheduler.running,
    )

    return CronStatus(
        scheduler_running=scheduler.running,
        next_run=min(next_runs).isoformat() if next_runs else None,
        jobs=jobs_info,
        jobs_count=len(jobs),
        config={
            "workers": WORKERS_COUNT,
            "parse_on_startup": PARSE_ON_STARTUP,
            "day_interval_hours": DAY_INTERVAL_HOURS,
            "night_interval_hours": NIGHT_INTERVAL_HOURS,
            "timezone": TIMEZONE,
            "startup_parse_completed": startup_parse_completed,
        },
    )


@app.get("/parse", response_model=ParseResult)
async def parse_group(
    group_id: int = Query(..., description="ID группы для парсинга", gt=0)
):
    """
    Парсинг расписания конкретной группы по запросу.

    Args:
        group_id: ID группы для парсинга

    Returns:
        Результат парсинга с детальной статистикой

    Raises:
        HTTPException: При ошибке парсинга
    """
    start_time = datetime.now()

    logger.info(
        "manual_parsing_requested",
        group_id=group_id,
        timestamp=start_time.isoformat(),
        request_type="manual",
    )

    try:
        # Парсим одну группу
        results = await parse_groups_batch([group_id])

        if not results:
            logger.error(
                "manual_parsing_no_results",
                group_id=group_id,
            )
            raise HTTPException(
                status_code=500, detail="Parsing failed: no results returned"
            )

        result = results[0]
        duration = (datetime.now() - start_time).total_seconds()

        if not result.status:
            logger.warning(
                "manual_parsing_failed",
                group_id=group_id,
                errors=result.errors,
                duration_seconds=round(duration, 2),
            )
            raise HTTPException(
                status_code=422,
                detail={
                    "message": "Parsing failed",
                    "group_id": group_id,
                    "errors": result.errors,
                    "duration_seconds": round(duration, 2),
                },
            )

        logger.info(
            "manual_parsing_completed",
            group_id=group_id,
            lessons_added=result.lessons_added,
            lessons_updated=result.lessons_updated,
            lessons_deleted=result.lessons_deleted,
            duration_seconds=round(duration, 2),
            status="success",
        )

        return ParseResult(
            group_id=result.group_id,
            status=result.status,
            lessons_added=result.lessons_added or 0,
            lessons_updated=result.lessons_updated or 0,
            lessons_deleted=result.lessons_deleted or 0,
            errors=result.errors,
            duration_seconds=round(duration, 2),
        )

    except HTTPException:
        raise
    except Exception as e:
        duration = (datetime.now() - start_time).total_seconds()
        logger.error(
            "manual_parsing_error",
            group_id=group_id,
            error=str(e),
            error_type=type(e).__name__,
            duration_seconds=round(duration, 2),
            exc_info=True,
        )
        raise HTTPException(
            status_code=500,
            detail={
                "message": "Parsing error",
                "error": str(e),
                "error_type": type(e).__name__,
                "duration_seconds": round(duration, 2),
            },
        )


# === Запуск приложения ===

if __name__ == "__main__":
    import uvicorn

    logger.info(
        "uvicorn_server_starting",
        workers=WORKERS_COUNT,
        host="0.0.0.0",
        port=8000,
    )

    uvicorn.run(
        "main:app",  # Замените на имя вашего файла
        host="0.0.0.0",
        port=8000,
        reload=False,  # Отключить reload для production
        log_level="info",
        access_log=True,
        workers=WORKERS_COUNT,  # Управляется через .env
    )