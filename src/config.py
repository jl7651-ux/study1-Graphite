from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA_RAW = Path("/tmp/hn-data/2023")
DATA_PROCESSED = ROOT / "data" / "processed"
DATA_OUTPUT = ROOT / "data" / "output"
CHECKPOINT_DIR = ROOT / "data" / "checkpoints"
REPORTS = ROOT / "reports"

YEAR_START = "2023-01-01"
YEAR_END = "2024-01-01"
DROP_DAY = "2023-12-25"  # assignment: drop this day anyway
MAX_DEPTH = 3
MAX_COMMENTS_PER_STORY = 100
MAX_USED_COMMENTS = 20000
MIN_DESCENDANTS = 3
MIN_COMMENT_CHARS = 20
EVAL_SAMPLE_SIZE = 200
RANDOM_SEED = 4526

GRAPHFRAMES_PACKAGE = "io.graphframes:graphframes-spark3_2.12:0.12.3"

# Course-suggested cheap models. Override with env if needed.
CLAUDE_MODEL = "claude-haiku-5-5"
OPENAI_MODEL = "gpt-5.4-nano"
