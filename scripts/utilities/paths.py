import os
import tomllib

# Absolute path to the utilities directory
UTILITIES_DIR = os.path.dirname(os.path.abspath(__file__))

# Path to scripts directory (one level up from utilities)
SCRIPTS_DIR = os.path.abspath(os.path.join(UTILITIES_DIR, os.pardir))

# Path to project root (one level up from scripts)
PROJECT_ROOT = os.path.abspath(os.path.join(SCRIPTS_DIR, os.pardir))

# Root of the db/ and outputs/ folders: data_root in scripts/config.toml (absolute, or relative to PROJECT_ROOT), else PROJECT_ROOT
DATA_ROOT = PROJECT_ROOT
CONFIG_PATH = os.path.join(SCRIPTS_DIR, "config.toml")
if os.path.exists(CONFIG_PATH):
    with open(CONFIG_PATH, "rb") as f:
        DATA_ROOT = os.path.normpath(os.path.join(PROJECT_ROOT, os.path.expanduser(tomllib.load(f).get("data_root", "."))))

# Define all other paths relative to DATA_ROOT
DATABASE_DIR  = os.path.join(DATA_ROOT, "db")
DATABASE_SRC_PATH = os.path.join(DATABASE_DIR, "sukayu_historical_obs_daily.sqlite")
DATABASE_PATH     = os.path.join(DATABASE_DIR, "sukayu_historical_obs_daily_expanded.sqlite")

OUTPUTS_DIR = os.path.join(DATA_ROOT, "outputs")
ENSO_DIR    = os.path.join(OUTPUTS_DIR,       "enso")
FIGURES_DIR = os.path.join(OUTPUTS_DIR,       "figures")
DERIVED_DIR = os.path.join(OUTPUTS_DIR,       "derived")