"""
ETL Pipeline – Orchestrator
Runs the full Extract → Transform → Load pipeline with:
  - Structured logging (console + file)
  - Retry logic on failures
  - JSON audit manifest written after each run
"""

import os
import json
import logging
import time
from datetime import datetime

from extract import extract_all
from transform import transform_all
from load import load_all

# ── Logging setup ──────────────────────────────────────────────
LOG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'logs')
os.makedirs(LOG_DIR, exist_ok=True)

log_filename = os.path.join(LOG_DIR, f"etl_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log")

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s  %(levelname)-8s  %(message)s',
    datefmt='%H:%M:%S',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(log_filename, encoding='utf-8'),
    ]
)
logger = logging.getLogger(__name__)

AUDIT_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'etl_audit.json')
MAX_RETRIES = 3


def run_phase(name: str, fn, *args, retries: int = MAX_RETRIES):
    """Run a pipeline phase with automatic retry on failure."""
    for attempt in range(1, retries + 1):
        try:
            logger.info(f"{'─'*55}")
            logger.info(f"  PHASE: {name}  (attempt {attempt}/{retries})")
            logger.info(f"{'─'*55}")
            t0 = time.time()
            result = fn(*args)
            elapsed = time.time() - t0
            logger.info(f"  ✅  {name} completed in {elapsed:.1f}s")
            return result, elapsed
        except Exception as e:
            logger.error(f"  ❌  {name} failed (attempt {attempt}): {e}")
            if attempt == retries:
                raise
            wait = 2 ** attempt
            logger.info(f"  ⏳  Retrying in {wait}s ...")
            time.sleep(wait)


def write_audit(run_meta: dict):
    """Append run metadata to JSON audit log."""
    history = []
    if os.path.exists(AUDIT_PATH):
        with open(AUDIT_PATH, 'r') as f:
            history = json.load(f)
    history.append(run_meta)
    with open(AUDIT_PATH, 'w') as f:
        json.dump(history, f, indent=2, default=str)
    logger.info(f"  📋  Audit log updated: {AUDIT_PATH}")


def main():
    pipeline_start = datetime.now()
    logger.info("═" * 60)
    logger.info("  Movie Streaming Platform – ETL Pipeline")
    logger.info(f"  Run started: {pipeline_start.strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("═" * 60)

    run_meta = {
        'run_id':    pipeline_start.strftime('%Y%m%d_%H%M%S'),
        'start_time': pipeline_start.isoformat(),
        'status':    'RUNNING',
        'phases':    {},
        'row_counts': {},
    }

    try:
        # ── Phase 1: Extract ───────────────────────────────────
        raw, t_extract = run_phase('EXTRACT', extract_all)
        run_meta['phases']['extract'] = {'status': 'OK', 'elapsed_s': round(t_extract, 2)}
        run_meta['row_counts']['raw'] = {k: len(v) for k, v in raw.items()}

        # ── Phase 2: Transform ─────────────────────────────────
        transformed, t_transform = run_phase('TRANSFORM', transform_all, raw)
        run_meta['phases']['transform'] = {'status': 'OK', 'elapsed_s': round(t_transform, 2)}
        run_meta['row_counts']['transformed'] = {k: len(v) for k, v in transformed.items()}

        # ── Phase 3: Load ──────────────────────────────────────
        counts, t_load = run_phase('LOAD', load_all, transformed)
        run_meta['phases']['load'] = {'status': 'OK', 'elapsed_s': round(t_load, 2)}
        run_meta['row_counts']['loaded'] = counts

        # ── Summary ────────────────────────────────────────────
        total_elapsed = (datetime.now() - pipeline_start).total_seconds()
        run_meta['status'] = 'SUCCESS'
        run_meta['end_time'] = datetime.now().isoformat()
        run_meta['total_elapsed_s'] = round(total_elapsed, 2)

        logger.info("═" * 60)
        logger.info("  ✅  ETL PIPELINE COMPLETED SUCCESSFULLY")
        logger.info(f"  Total time: {total_elapsed:.1f}s")
        logger.info("")
        logger.info("  Rows loaded into Data Warehouse:")
        for tbl, cnt in counts.items():
            logger.info(f"    {tbl:25s}: {cnt:>10,}")
        logger.info("═" * 60)

    except Exception as e:
        run_meta['status'] = 'FAILED'
        run_meta['error']  = str(e)
        run_meta['end_time'] = datetime.now().isoformat()
        logger.error(f"═" * 60)
        logger.error(f"  ❌  ETL PIPELINE FAILED: {e}")
        logger.error(f"═" * 60)
        raise
    finally:
        write_audit(run_meta)


if __name__ == '__main__':
    main()
