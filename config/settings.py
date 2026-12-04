from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "retailrocket"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
REPORT_DIR = PROJECT_ROOT / "report"

EVENTS_FILE = RAW_DIR / "events.csv"
CATEGORY_TREE_FILE = RAW_DIR / "category_tree.csv"
ITEM_PROPERTIES_FILES = [
    RAW_DIR / "item_properties_part1.csv",
    RAW_DIR / "item_properties_part2.csv",
]

DWD_EVENTS_DIR = PROCESSED_DIR / "dwd_events"
DWS_SESSIONS_DIR = PROCESSED_DIR / "dws_sessions"
ADS_FUNNEL_DIR = PROCESSED_DIR / "ads_funnel"
ANOMALY_DIR = PROCESSED_DIR / "anomaly"

DAILY_FUNNEL_CSV = REPORT_DIR / "daily_funnel.csv"
ANOMALY_CSV = REPORT_DIR / "anomaly.csv"
SESSION_METRICS_CSV = REPORT_DIR / "session_metrics.csv"

SESSION_TIMEOUT_SECONDS = 30 * 60
MIN_VISITOR_ID = 1
