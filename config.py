import os
import sys
from pathlib import Path

# Base directories
REPO_DIR = Path(__file__).resolve().parent
DATA_DIR = REPO_DIR / 'data'

# Add polyglot-names to path (until it gets a proper setup.py)
POLYGLOT_NAMES_DIR = os.environ.get('POLYGLOT_NAMES_DIR',
                                     str(REPO_DIR.parent / 'polyglotnames'))
if POLYGLOT_NAMES_DIR not in sys.path:
    sys.path.insert(0, POLYGLOT_NAMES_DIR)

# Wikidata dump settings
BASE_DIR = os.environ.get('WIKIDATA_BASE_DIR', '/data/wikidata')
WIKIDATA_DUMP_URL = 'https://dumps.wikimedia.org/wikidatawiki/entities/latest-all.json.gz'
WIKIDATA_DUMP_PATH = os.path.join(BASE_DIR, 'latest-all.json.gz')

# Output settings
OUTPUT_DIR = os.environ.get('WIKIDATA_OUTPUT_DIR', '/data/wikidata/ml_output')

# Processing defaults
DEFAULT_BATCH_SIZE = 100_000
DEFAULT_NUM_PROCESSES = os.cpu_count()
