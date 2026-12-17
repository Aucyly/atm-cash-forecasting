"""Историческая проверка и слепое прогнозирование без записи в базу."""
import argparse
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.forecasting.features import read_panel
from src.forecasting.experiment import run

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", required=True, type=Path)
    run(read_panel(parser.parse_args().report))
