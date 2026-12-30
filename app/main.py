from fastapi import FastAPI
from contextlib import asynccontextmanager
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from datetime import datetime
import asyncio
import json
import os
import time
import urllib.request
from dotenv import load_dotenv

from app.rabbitmq_pub import publish_message
from app.redis_cache_checker import get_missing_cache_keys, REQUIRED_CACHE_KEYS
from datetime import datetime, timedelta

load_dotenv()

def parse_cron_config(env_var: str, default: str) -> dict:
    config_str = os.getenv(env_var, default)
    config = {}
    for pair in config_str.split(','):
        if '=' in pair:
            key, value = pair.strip().split('=', 1)
            config[key.strip()] = value.strip()
    return config

is_yesterday_processed = False

# ---------- Job functions ----------
async def process_temp_attendance_data():
    global is_yesterday_processed

    now_date = datetime.now().strftime("%Y-%m-%d")
    await publish_message(
        "processTempData_trigger_queue",
        {
            "start_date": now_date,
            "end_date": now_date,
        },
    )
    if is_yesterday_processed == False or now_date != is_yesterday_processed:

        yesterday = datetime.now() - timedelta(days=1)
        yesterday_date = yesterday.strftime("%Y-%m-%d")
        await publish_message(
            "processTempData_trigger_queue",
            {
                "start_date": yesterday_date,
                "end_date": yesterday_date,
            },
        )
        is_yesterday_processed = now_date
        
        
# --------------- Employee Deactivation ---------------
async def employee_deactivation():
    now_date = datetime.now().strftime("%Y-%m-%d")
    await publish_message(
        "employeeDeactivation_trigger_queue",
        {
            "date": now_date
        },
    )
    
# --------------- Legacy ERP sync (nightly repair of old ERP mirror) ---------------
async def legacy_sync():
    await publish_message(
        "legacySync_trigger_queue",
        {
            "type": "all"
        },
    )

# --------------- Insert Weekend Holidays ---------------
async def insert_weekend_holidays():
    year = datetime.now().strftime("%Y")
    await publish_message(
        "insertWeekendHolidays_trigger_queue",
        {
            "year": year,
        },
    )

# --------------- Confirm Provisional Employees ---------------
async def confirm_provisional_employees():
    await publish_message(
        "confirmProvisionalEmployees_trigger_queue",
        {
            "date": datetime.now().strftime("%Y-%m-%d"),
        },
    )
    
# --------------- Check Inactive Employees ---------------
async def sync_roster_assignments():
    await publish_message(
        "syncRosterAssignments_trigger_queue",
        {
            "date": datetime.now().strftime("%Y-%m-%d"),
        },
    )
    
# --------------- Fiscal Year Closing ---------------
async def fiscal_year_closing():
    await publish_message(
        "fiscalYearClosing_trigger_queue",
        {
            "date": datetime.now().strftime("%Y-%m-%d"),
        },
    )

# --------------- Activate PF Policy ---------------
async def activate_pf_policy():
    await publish_message(
        "activatePfPolicy_trigger_queue",
        {
            "date": datetime.now().strftime("%Y-%m-%d"),
        },
    )
    
# --------------- Employee Transfer Apply (Periodic, on effective_date) ---------------
async def employee_transfer_apply():
    await publish_message(
        "employeeTransferApply_trigger_queue",
        {
            "date": datetime.now().strftime("%Y-%m-%d"),
        },
    )

# --------------- Increments whose effective month has come (hr-admin writes the salary; safe to repeat) ---------------
def _post_hr_admin(url: str) -> dict:
    req = urllib.request.Request(url, data=b'{}', method='POST',
                                 headers={'Content-Type': 'application/json', 'Accept': 'application/json', 'X-Caller': 'task-scheduler'})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())


async def increment_apply():
    try:
        data = (await asyncio.to_thread(_post_hr_admin, INCREMENT_APPLY_URL)).get('data') or {}
        if data.get('applied') or data.get('failed'):
            print(f"[increment-apply] {data}")
    except Exception as e:
        print(f"[increment-apply] failed, next run retries: {e}")


# --------------- Approved rejoins whose date has come: the employee is active again (hr-admin does it; safe to repeat) ---------------
async def rejoin_activate():
    try:
        data = (await asyncio.to_thread(_post_hr_admin, REJOIN_ACTIVATE_URL)).get('data') or {}
        if data.get('activated') or data.get('failed'):
            print(f"[rejoin-activate] {data}")
    except Exception as e:
        print(f"[rejoin-activate] failed, next run retries: {e}")


# --------------- CPL Expiry (00:00: days whose validity_date was yesterday leave the leave balance) ---------------
async def cpl_expiry():
    await publish_message(
        "cplExpiry_trigger_queue",
        {
            "date": datetime.now().strftime("%Y-%m-%d"),
        },
    )

# --------------- Year Setup Check (daily: active employees without this year's leave, weekends or holidays) ---------------
async def year_setup_check():
    await publish_message(
        "yearSetupCheck_trigger_queue",
        {
            "date": datetime.now().strftime("%Y-%m-%d"),
        },
    )

# --------------- Absent Bridge Merge ---------------
async def absent_bridge_merge():
    # Runs daily. Process the month of yesterday (last fully processed day);
    # during the first 5 days also re-run the previous month so chains that
    # end in the new month's first working days are resolved.
    today = datetime.now()
    yesterday = today - timedelta(days=1)
    months = [(yesterday.year, yesterday.month)]

    if today.day <= 5:
        prev_month_last_day = today.replace(day=1) - timedelta(days=1)
        prev = (prev_month_last_day.year, prev_month_last_day.month)
        if prev not in months:
            months.insert(0, prev)

    for year, month in months:
        await publish_message(
            "processSandwichedHolidays_trigger_queue",
            {
                "year": f"{year}",
                "month": f"{month:02d}",
            },
        )


# async def generate_report():
#     await publish_message("reports_queue", {"task": "generate_report"})


# async def cleanup_logs():
#     await publish_message("cleanup_queue", {"task": "cleanup_logs"})

# async def test_publish():
#     await publish_message("test_queue", {"test": "hello", "timestamp": str(datetime.now())})
# async def test_publish():
#     await publish_message("test_queue", {"test": "hello", "timestamp": str(datetime.now())})


# ---------- Cache warmup (before scheduler) ----------
async def ensure_cache_indexes():
    print(f"[cache-warmup] Checking {len(REQUIRED_CACHE_KEYS)} required cache keys in Redis...")
    missing = await get_missing_cache_keys()
    if missing:
        print(f"[cache-warmup] Missing {len(missing)} cache keys: {missing}")
        # *_trigger_queue is consumed by hr-bg-service rabbitmq:consume-triggers, which accepts
        # this raw JSON and dispatches CacheRegenerateJob. cacheRegenerate_queue itself is a
        # Laravel queue:work queue and rejects raw JSON (no job envelope).
        print("[cache-warmup] Triggering full cache bg job via cacheRegenerate_trigger_queue")
        await publish_message(
            "cacheRegenerate_trigger_queue",
            {"type": []},
        )
    else:
        print("[cache-warmup] All cache keys present; skipping cache bg job.")
    return missing


# ---------- Job tracking (hr-bg-service/docs/job-failure-tracking-plan.html) ----------
# job_runs.job in hr-bg is the trigger queue's base name; most job ids are that name + '_job'
JOB_QUEUE = {'absentBridgeMerge_job': 'processSandwichedHolidays'}
DOW = ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun']  # APScheduler numbers days from Monday, cron from Sunday


def cron_expr(trigger) -> str:
    """APScheduler CronTrigger -> 5-field cron for hr-bg's watchdog (seconds and year are dropped)."""
    f = {field.name: str(field) for field in trigger.fields}
    # ponytail: numeric day_of_week becomes names; a wrap-around range like 'sat-mon' is not handled
    dow = ''.join(DOW[int(c)] if c.isdigit() else c for c in f['day_of_week'])
    return f"{f['minute']} {f['hour']} {f['day']} {f['month']} {dow}"


async def publish_registry():
    """Tells hr-bg every cron job, so its watchdog can spot runs that never happened."""
    jobs = [
        {
            'id': job.id,
            'job': JOB_QUEUE.get(job.id, job.id.removesuffix('_job')),
            'cron': cron_expr(job.trigger),
            'timezone': str(job.trigger.timezone),
            'next_run_time': job.next_run_time.isoformat() if job.next_run_time else None,
        }
        for job in scheduler.get_jobs() if job.id not in ('crossWatch_job', 'incrementApply_job', 'rejoinActivate_job')  # these never report to hr-bg
    ]
    try:
        await publish_message('schedulerRegistry_trigger_queue', {'jobs': jobs})
    except Exception as e:
        print(f"[registry] publish failed: {e}")


HR_BG_HEALTH_URL = os.getenv('HR_BG_HEALTH_URL', 'http://hr-bg-service/api/jobs/health')
# Same Slack-compatible webhook as hr-bg's job alerts (app/Support/Alert.php); unset = log only
JOB_ALERT_WEBHOOK_URL = os.getenv('JOB_ALERT_WEBHOOK_URL', '')
WATCHDOG_STALE_S = 180
INCREMENT_APPLY_URL = os.getenv('INCREMENT_APPLY_URL', 'http://hr-admin-backend/api/increment-promotion-records/apply-due')
REJOIN_ACTIVATE_URL = os.getenv('REJOIN_ACTIVATE_URL', 'http://hr-admin-backend/api/offboarding/rejoin/activate-due')
REMIND_EVERY_S = 3600
cross_watch_failures = 0
cross_watch_alerting = False
cross_watch_alerted_at = 0.0


def _fetch_health() -> dict:
    req = urllib.request.Request(HR_BG_HEALTH_URL, headers={'X-Caller': 'task-scheduler'})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())


def _post_webhook(text: str) -> None:
    req = urllib.request.Request(
        JOB_ALERT_WEBHOOK_URL,
        data=json.dumps({'text': text}).encode(),
        headers={'Content-Type': 'application/json'},
    )
    urllib.request.urlopen(req, timeout=10).close()


async def send_alert(text: str) -> None:
    """hr-bg can't send this one: it's the thing that's down."""
    if not JOB_ALERT_WEBHOOK_URL:
        return
    try:
        await asyncio.to_thread(_post_webhook, text)
    except Exception as e:
        print(f"[cross-watch] webhook failed: {e}")


async def cross_watch():
    """hr-bg watches the scheduler; this watches hr-bg's watchdog back."""
    global cross_watch_failures, cross_watch_alerting, cross_watch_alerted_at
    try:
        age = (await asyncio.to_thread(_fetch_health)).get('heartbeats', {}).get('watchdog')
        if age is None:
            problem = "hr-bg reports no watchdog heartbeat at all"
        else:
            problem = None if age < WATCHDOG_STALE_S else f"hr-bg watchdog heartbeat is {age}s old"
    except Exception as e:
        problem = f"hr-bg-service not answering {HR_BG_HEALTH_URL}: {e}"

    cross_watch_failures = cross_watch_failures + 1 if problem else 0
    if problem:
        print(f"[cross-watch] check failed ({cross_watch_failures}x): {problem}")
    # Two misses in a row, so a container restart doesn't raise it
    if problem and cross_watch_failures >= 2 and not cross_watch_alerting:
        cross_watch_alerting = True
        cross_watch_alerted_at = time.time()
        print(f"[cross-watch] ALERT {problem}")
        await send_alert(f":red_circle: *hr-bg-service down* (seen by task-scheduler)\n{problem}\nJobs may not be running or tracked.")
    elif problem and cross_watch_alerting and time.time() - cross_watch_alerted_at >= REMIND_EVERY_S:
        cross_watch_alerted_at = time.time()
        print(f"[cross-watch] STILL DOWN {problem}")
        await send_alert(f":red_circle: *still down* hr-bg-service ({cross_watch_failures} failed checks)\n{problem}")
    elif not problem and cross_watch_alerting:
        cross_watch_alerting = False
        print("[cross-watch] RESOLVED hr-bg-service and its watchdog are healthy again")
        await send_alert(":large_green_circle: *resolved* hr-bg-service and its watchdog are healthy again")


# ---------- Scheduler lifecycle ----------
scheduler = AsyncIOScheduler()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Add cron jobs – same intervals you need
    scheduler.add_job(
        process_temp_attendance_data, 
        'cron', 
        **parse_cron_config('CRON_PROCESS_TEMP_ATTENDANCE', 'hour=*/1'),
        misfire_grace_time=30, 
        id='processTempData_job', 
        max_instances=1
    )
    scheduler.add_job(
        employee_deactivation, 
        'cron', 
        **parse_cron_config('CRON_EMPLOYEE_DEACTIVATION', 'hour=0,minute=0'),
        misfire_grace_time=30, 
        id='employeeDeactivation_job', 
        max_instances=1
    )
    scheduler.add_job(
        insert_weekend_holidays, 
        'cron', 
        **parse_cron_config('CRON_INSERT_WEEKEND_HOLIDAYS', 'month=1,day=1,hour=0,minute=0,second=0'),
        misfire_grace_time=30, 
        id='insertWeekendHolidays_job', 
        max_instances=1
    )
    scheduler.add_job(
        confirm_provisional_employees,
        'cron', 
        **parse_cron_config('CRON_CONFIRM_PROVISIONAL_EMPLOYEES', 'minute=*/1'),
        misfire_grace_time=30, 
        coalesce=True, 
        id='confirmProvisionalEmployees_job', 
        max_instances=1
    )
    scheduler.add_job(
        sync_roster_assignments,
        'cron', 
        **parse_cron_config('CRON_SYNC_ROSTER_ASSIGNMENTS', 'minute=*/5'),
        misfire_grace_time=30, 
        coalesce=True, 
        id='syncRosterAssignments_job', 
        max_instances=1
    )
    scheduler.add_job(
        fiscal_year_closing,
        'cron', 
        **parse_cron_config('CRON_FISCAL_YEAR_CLOSING', 'month=1,day=1,hour=0,minute=0,second=0'),
        misfire_grace_time=30, 
        id='fiscalYearClosing_job', 
        max_instances=1
    )
    scheduler.add_job(
        activate_pf_policy,
        'cron',
        **parse_cron_config('CRON_ACTIVATE_PF_POLICY', 'hour=0,minute=0,second=0'),
        misfire_grace_time=30,
        id='activatePfPolicy_job',
        max_instances=1
    )

    scheduler.add_job(
        employee_transfer_apply,
        'cron',
        **parse_cron_config('CRON_EMPLOYEE_TRANSFER_APPLY', 'hour=0,minute=0,second=0'),
        misfire_grace_time=30,
        id='employeeTransferApply_job',
        max_instances=1
    )

    scheduler.add_job(
        increment_apply,
        'cron',
        **parse_cron_config('CRON_INCREMENT_APPLY', 'minute=10'),
        misfire_grace_time=30,
        id='incrementApply_job',
        max_instances=1
    )

    # hourly; the first run of a day is before the shifts start, so a rejoin date gets its attendance and login
    scheduler.add_job(
        rejoin_activate,
        'cron',
        **parse_cron_config('CRON_REJOIN_ACTIVATE', 'minute=5'),
        misfire_grace_time=30,
        id='rejoinActivate_job',
        max_instances=1
    )

    scheduler.add_job(
        cpl_expiry,
        'cron',
        **parse_cron_config('CRON_CPL_EXPIRY', 'hour=0,minute=0,second=0'),
        misfire_grace_time=30,
        id='cplExpiry_job',
        max_instances=1
    )

    # after the midnight jobs (year closing, holidays), so 1 January is checked the same night
    scheduler.add_job(
        year_setup_check,
        'cron',
        **parse_cron_config('CRON_YEAR_SETUP_CHECK', 'hour=1,minute=0,second=0'),
        misfire_grace_time=30,
        id='yearSetupCheck_job',
        max_instances=1
    )

    # --------------- Absent Bridge Merge ---------------
    scheduler.add_job(
        absent_bridge_merge,
        'cron', 
        **parse_cron_config('CRON_ABSENT_BRIDGE_MERGE', 'hour=2,minute=0,second=0'),
        misfire_grace_time=30, 
        id='absentBridgeMerge_job', 
        max_instances=1
    )
    
    scheduler.add_job(
        legacy_sync,
        'cron',
        **parse_cron_config('CRON_LEGACY_SYNC', 'hour=2,minute=0'),
        misfire_grace_time=30,
        id='legacySync_job',
        max_instances=1
    )

    # scheduler.add_job(check_inactive_employees, 'cron', hour=2, minute=0)
    # scheduler.add_job(generate_report, 'cron', minute='*/30')
    # scheduler.add_job(cleanup_logs, 'cron', day_of_week='sun', hour=3, minute=0)
    # scheduler.add_job(test_publish, 'interval', seconds=30, id='test_rabbitmq_job')

    scheduler.add_job(cross_watch, 'interval', seconds=60, id='crossWatch_job', max_instances=1)

    await ensure_cache_indexes()

    scheduler.start()
    await publish_registry()
    print("✅ Scheduler started (including test job).")
    yield
    scheduler.shutdown()
    print("✅ Scheduler stopped (including test job)..")


app = FastAPI(lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}
    
@app.post("/trigger/test")
async def trigger_test():
    await test_publish()
    return {"status": "test published"}
