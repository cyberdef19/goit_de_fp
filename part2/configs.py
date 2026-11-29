from pathlib import Path


WHITESPACE = r"(?U)\s+"
UNWANTED_CHARACTERS = r"""[^\p{L}\p{M}\p{N} ,.'"’\p{Pd}]"""

BASE_URL = "https://ftp.goit.study/neoversity"
LANDING_DIR = Path(__file__).resolve().parent.parent / "landing"
BRONZE_DIR = Path(__file__).resolve().parent /"bronze"
SILVER_DIR = Path(__file__).resolve().parent / "silver"
GOLD_DIR = Path(__file__).resolve().parent /"gold"
athlete_file = "athlete_bio.csv"
result_file = "athlete_event_results.csv"

avg_stats = "avg_stats"