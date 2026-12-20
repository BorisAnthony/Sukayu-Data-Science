import os
import tomllib

# Absolute path to the utilities directory
UTILITIES_DIR = os.path.dirname(os.path.abspath(__file__))

# Path to scripts directory (one level up from utilities)
SCRIPTS_DIR = os.path.abspath(os.path.join(UTILITIES_DIR, os.pardir))

# Path to project root (one level up from scripts)
PROJECT_ROOT = os.path.abspath(os.path.join(SCRIPTS_DIR, os.pardir))

# All data paths come from scripts/config.toml (required, see scripts/config.toml.sample)
CONFIG_PATH = os.path.join(SCRIPTS_DIR, "config.toml")
if not os.path.exists(CONFIG_PATH):
    raise SystemExit(f"Missing {CONFIG_PATH}. Copy scripts/config.toml.sample to scripts/config.toml and edit it.")
with open(CONFIG_PATH, "rb") as f:
    CONFIG = tomllib.load(f)

# data_root_path is absolute, or relative to PROJECT_ROOT
DATA_ROOT_PATH = os.path.normpath(os.path.join(PROJECT_ROOT, os.path.expanduser(CONFIG["data_root_path"])))

DATABASE_PATH     = os.path.join(DATA_ROOT_PATH, CONFIG["database_dir"])
DATABASE_SRC_FILE = os.path.join(DATABASE_PATH,  CONFIG["database_src_file"])
DATABASE_EXP_FILE = os.path.join(DATABASE_PATH,  CONFIG["database_exp_file"])

OUTPUT_PATH = os.path.join(DATA_ROOT_PATH, CONFIG["output_dir"])
ENSO_DIR    = os.path.join(OUTPUT_PATH,    CONFIG["enso_dir"])
SUKAYU_DIR  = os.path.join(OUTPUT_PATH,    CONFIG["sukayu_dir"])
FIGURES_DIR = os.path.join(OUTPUT_PATH,    CONFIG["figures_dir"])