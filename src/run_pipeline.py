import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.ods2dwd import main as run_ods2dwd
from src.dws_session import main as run_dws
from src.ads_funnel import main as run_ads
from src.anomaly import main as run_anomaly
from src.export_csv import main as run_export


def main() -> None:
    run_ods2dwd()
    run_dws()
    run_ads()
    run_anomaly()
    run_export()
    print("Pipeline completed.")


if __name__ == "__main__":
    main()
