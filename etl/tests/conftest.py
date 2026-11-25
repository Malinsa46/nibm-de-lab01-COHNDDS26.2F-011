import sys
from pathlib import Path

# Make tests/fixture_data.py importable from every test directory.
sys.path.insert(0, str(Path(__file__).parent))
