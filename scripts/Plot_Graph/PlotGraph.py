import argparse
from datetime import datetime, timedelta
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
from matplotlib import transforms
import pandas as pd

import os
import sys
# ../../utilities
sys.path.append(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "utilities"))
# Import modules in scripts/utilities/
from paths import (DATABASE_EXP_FILE, FIGURES_DIR)
from utils import (db_connect, db_query, is_after_month_day)
from i10n import (TRANSLATIONS)

# # Debug Print
# print (PROJECT_ROOT)
# print (SCRIPTS_DIR)
# print (UTILITIES_DIR)
# print (FIGURES_DIR)
# print (DATABASE_PATH)
# print (DATABASE_EXP_FILE)
# sys.exit()

# ==============================================================================
# L10N SETTINGS
LANGS = list(TRANSLATIONS.keys())
# LANGS = ['en']  # Uncomment and set to a specific language for testing


# ==============================================================================
# CONSTANTS
# Snow depth milestone constants
RANGE_START = 50
RANGE_END = 600
RANGE_STEP = 50
DEPTH_LINE = True  # Draw the daily snowdepth line (--no-depth-line turns it off)
# Temperature visualization constants
TEMP_MAX = 15  # Maximum temperature shown (°C)
TEMP_MIN = -15  # Minimum temperature shown (°C)
TEMP_RANGE = TEMP_MAX - TEMP_MIN
# Display constants
PIXEL_DEPTH = 3 # 1/2/3 for different display resolutions

# STYLE: COLOURS
# Seasons band
SEASON_COLORS = {
    'aut': '#D9A18C',  # Light umber for autumn
    'win': '#94BDD1',  # Light blue-grey for winter
    'spr': '#AEC99C',  # Light green for spring
    'sum': '#F5DFA3'   # Dusty yellow for summer
}
COLOR_SEASON_TEXT = '#333333'       # Season names and start dates
COLOR_BASELINE = 'black'            # Line along the top of the seasons band (Y=0)
COLOR_JAN1_TICK = 'white'           # Jan 1st mark across the seasons band
COLOR_JAN1_TICK_AXIS = 'black'      # Jan 1st mark below the seasons band
# Snowfall & snow depth
COLOR_SNOWFALL = '#4682B4'          # Daily snowfall bars (steel blue)
COLOR_SNOWFALL_MARKER = '#2778BE'       # First / last snowfall
COLOR_SNOWFALL_SUBS_MARKER = '#325C81'  # First / last substantial snowfall
COLOR_SNOWFALL_TOTAL = COLOR_SNOWFALL_SUBS_MARKER  # Header: total snowfall, same as max depth
COLOR_SNOWFALL_ACC_LINE = COLOR_SNOWFALL_MARKER     # Experimental: season-to-date cumulative snowfall line
COLOR_SNOWFALL_ACC_EXIT_LABEL = COLOR_SNOWFALL_SUBS_MARKER  # Experimental: label where the cumulative line goes off-chart
COLOR_SNOWFALL_ACC_EXIT_MARKER = COLOR_SNOWFALL_SUBS_MARKER  # Experimental: marker where the cumulative line goes off-chart
# Snow Depth
COLOR_DEPTH_MAX_MARKER = "#A055A3"    # Max snow depth marker (tick and labels)
COLOR_DEPTH_LINE = "#C472C9"          # Daily snowdepth line
COLOR_DEPTH_BLOCK = "#f1f1f1"       # Snow depth milestone blocks (fill)
COLOR_DEPTH_BLOCK_EDGE = "#cccccc"  # Snow depth milestone blocks (borders)
COLOR_DEPTH_LABEL = "#CCCCCC"       # Snow depth milestone date labels
COLOR_DEPTH_FIN_MARKER = COLOR_DEPTH_MAX_MARKER  # Snow depth "fin" date (tick and labels), same as max depth
# Temperature
COLOR_TEMP_WARM = '#E74C3C'         # Temperature line above 0 °C, +10 °C label
COLOR_TEMP_COLD = '#2778BE'         # Temperature line below 0 °C, -10 °C label
COLOR_TEMP_REF_LINE = '#000000'     # -10 / 0 / +10 °C reference lines
COLOR_TEMP_AXIS = '#999999'         # Temperature axis ticks and 0 °C label
# Axes & grid
COLOR_GRID = '#cccccc'              # Background grid
COLOR_X_AXIS = '#999999'            # Month labels and ticks
COLOR_X_GRID = '#333333'            # Month axis grid lines
COLOR_X_AXIS_TICK_LABEL_BG = 'white'  # Background behind month labels
COLOR_Y_AXIS = '#cccccc'            # Depth axis spine, ticks and labels
COLOR_Y_GRID = '#333333'            # Depth axis grid lines
# ENSO label colours, same red & blue as the temperature labels
ENSO_COLORS = {'El Niño': COLOR_TEMP_WARM, 'La Niña': COLOR_TEMP_COLD}
COLOR_ENSO_NEUTRAL = 'black'
COLOR_ATTRIBUTION = '#999999'       # JMA source attribution (bottom-left)

# STYLE: LINE WIDTHS (in px at 1x; most uses are scaled with pxd())
# TODO: Make the seasons band top line consistent across all outputs.
#   plot_seasons_only() draws it with pxd(LW_BASELINE) (1.5 px at PIXEL_DEPTH 3);
#   the two snow depth charts draw it unscaled with LW_BASELINE (0.5 px).
#   Pick one width and apply it the same way everywhere.
LW_BASELINE = 0.5
LW_JAN1_TICK = 2
LW_DEPTH_LINE = 1.5
LW_SNOWFALL_ACC_LINE = 1
LW_MAX_DEPTH_TICK = 1       # Max snow depth and "fin" marker ticks
MAX_DEPTH_TICK_HEIGHT = 30  # In chart units (cm); clears the depth block date labels
ACC_EXIT_DROP = 1          # Experimental: off-chart label and tick sit this far (cm) below the top grid line
LW_DEPTH_BLOCK_EDGE = 1
LW_MARKER = 2               # Snowfall markers
LW_TEMP_LINE = 1.5
LW_TEMP_REF_LINE = 0.5
LW_GRID = 0.5
SNOWFALL_BAR_WIDTH = 0.75   # In days

# STYLE: ALPHAS
ALPHA_GRID = 0
ALPHA_X_GRID = 0.1
ALPHA_Y_GRID = 0.1
ALPHA_JAN1_TICK = 0.3
ALPHA_JAN1_TICK_AXIS = 0.6
ALPHA_TEMP_REF_LINE = 0.25

# LAYOUT: positions for the two snow depth charts, in chart units (Y=0 is the top of the seasons band)
LAYOUTS = {
    'no_temps': {
        'season_bottom': -50,              # Bottom of the seasons band
        'y_min': -300,                     # Bottom of the chart
        'season_label_y': (-17, -36),      # Season name, season start date
        'jan1_tick_bottom': -51,           # Jan 1st mark across the seasons band ends here…
        'jan1_axis_tick_bottom': -68,      # …and continues below it to here
        'markers_y': (-52, -110, -160),    # Snowfall markers: top, bottom, substantial-snowfall bottom
        'x_spine': ('axes', 0.275),        # Month axis position
    },
    'full': {
        'season_bottom': -200,
        'y_min': -320,
        'season_label_y': (-160, -180),
        'jan1_tick_bottom': -200,
        'jan1_axis_tick_bottom': -218,
        'markers_y': (-200, -260, -310),
        'x_spine': ('data', -200),
    },
}

# HEADER: (px right, px up) from the chart's top-left corner to the text's baseline, at 1x
HEADER_LOCATION_XY = (0, 71)
HEADER_TITLE_XY = (0, 42)
HEADER_ENSO_XY = (0, 15)
HEADER_SNOWFALL_XY = (-8, 15)  # From the chart's top-right corner to the text's right end; negative x = left

# JMA attribution, bottom-left of every render (required by JMA's terms of use)
ATTRIBUTION_FONT_SIZE = 'xx-small'  # Relative to the base font size
ATTRIBUTION_BOTTOM_PX = 4           # Gap between the attribution and the bottom edge of the image (px at 1x)
SEASONS_ONLY_ATTRIBUTION_PX = 28    # Extra band below the seasons-only strip, for the attribution
# SEASON_BLOCK_HEIGHT = 180  # Increased height for season blocks to accommodate temperature chart


# ==============================================================================
# ARGUMENT PARSING
def parse_arguments():
    """
    Parse command-line arguments for the script.
    
    Returns:
        argparse.Namespace: The parsed command-line arguments
    """
    parser = argparse.ArgumentParser(description='Generate winter data visualizations and optionally create videos.')
    
    # Basic options
    parser.add_argument('--output-dir', dest='output_dir', type=str, default=FIGURES_DIR,
                        help='Directory to save the output images (default: "../outputs/figures")')
    parser.add_argument('--db-path', dest='db_path', type=str, default=DATABASE_EXP_FILE,
                        help='Path to the SQLite database file')
    
    # Language options
    parser.add_argument('--languages', dest='languages', type=str, nargs='+', default=LANGS,
                        help='Languages to generate visualizations for (default: en)')
    
    # Visualization type options
    parser.add_argument('--full', dest='full', action='store_true', default=False,
                        help='Generate full visualizations (default: False)')
    parser.add_argument('--no-temps', dest='no_temps', action='store_true', default=False,
                        help='Generate temp-less visualizations (default: False)')
    parser.add_argument('--seasons-only', dest='seasons_only', action='store_true', default=False,
                        help='Generate seasons-only visualizations (default: False)')
    parser.add_argument('--no-depth-line', dest='depth_line', action='store_false',
                        help='Do not draw the daily snowdepth line (default: drawn)')
    
    # Winter year selection
    parser.add_argument('--winters', dest='winters', type=str, nargs='+',
                        help='Specific winter years to process (e.g., "2020-21 2021-22"). If not specified, process all winters.')
    
    # Video generation
    parser.add_argument('--video', dest='video', action='store_true',
                        help='Create videos from the generated PNG files')
    parser.add_argument('--only-video', dest='only_video', action='store_true',
                        help='Skip image generation and only create videos from existing PNG files')
    parser.add_argument('--frame-duration', dest='frame_duration', type=float, default=1,
                        help='Duration for each frame in the video in seconds (default: 1)')
    
    return parser.parse_args()



# ==============================================================================
# FUNCTIONS
def pxd(num):
    return num * PIXEL_DEPTH

def enso_label(enso, t):
    if not enso['type']:
        return t['enso']['neutral']
    return t['enso'][enso['strength']] + t['enso'][enso['type']]

# Add this helper function to the top section
def adjust_date_range(year):
    """
    Creates a consistent date range regardless of leap years.
    
    Args:
        year (int): Start year of winter season
        
    Returns:
        tuple: (start_date, end_date) with consistent 304-day span
    """
    start_date = datetime(year, 9, 1)
    # Check if year+1 is a leap year
    is_leap = ((year + 1) % 4 == 0) and ((year + 1) % 100 != 0 or (year + 1) % 400 == 0)
    
    if is_leap:
        # Use June 30 in leap years (304 days total)
        end_date = datetime(year + 1, 6, 30)
    else:
        # Use July 1 in regular years (304 days total)
        end_date = datetime(year + 1, 7, 1)
        
    return start_date, end_date

# ------------------------------------------------------------------------------
# Language selection
def set_language(lang='en'):
    if lang not in TRANSLATIONS:
        raise ValueError(f"Language '{lang}' not supported. Available languages: {', '.join(TRANSLATIONS.keys())}")
    return TRANSLATIONS[lang]


# ------------------------------------------------------------------------------
# Load Winter Data
def load_winter_data(winter_year, db_path):
    """
    Load winter data for a specific winter year from the SQLite database.
    
    Args:
        winter_year (str): The winter season in format 'YYYY-YY'
        db_path (str): Path to the SQLite database file
    
    Returns:
        dict: Structured data for the winter season
    """
    # Connect to the database
    conn = db_connect(db_path)
    if not conn:
        print(f"Failed to connect to database to load data for {winter_year}")
        return None
    
    # Query for the specified winter year
    query = f"SELECT * FROM sukayu_winters WHERE season = '{winter_year}'"
    result = db_query(query, conn)
    
    # If no data found, return None
    if result is None or result.empty:
        conn.close()
        return None
    
    # Convert the DataFrame row to a dictionary for easier access
    row = result.iloc[0].to_dict()
    
    # Extract years from winter_year (e.g., "2023-24" -> 2023, 2024)
    start_year = int(winter_year.split('-')[0])
    end_year = start_year + 1
    
    # Query daily data for this winter period (September 1 of start_year to June 30 of end_year)
    daily_query = f"""
    SELECT update_date, snowfall, snowfall_season_acc_sofar, snowdepth, temp_avg_7dcra 
    FROM obs_sukayu_daily 
    WHERE update_date BETWEEN '{start_year}-09-01' AND '{end_year}-06-30' 
    ORDER BY update_date
    """
    daily_data = db_query(daily_query, conn)
    
    # Close connection
    conn.close()
    
    # If no daily data found, create empty DataFrame
    if daily_data is None or daily_data.empty:
        daily_data = pd.DataFrame(columns=['update_date', 'snowfall', 'snowfall_season_acc_sofar', 'snowdepth', 'temp_avg_7dcra'])
    
    # Convert update_date to datetime
    daily_data['update_date'] = pd.to_datetime(daily_data['update_date'])
    
    # Build depths and milestones data structure (same as before)
    depths = {
        'max': row['snowdepths_max'],
        'first': {},
        'last': {},
        'fin': row['snowdepths_fin']
    }
    
    milestones = {}
    
    # Populate depth milestones
    for depth in range(RANGE_START, RANGE_END, RANGE_STEP):
        first_date = row[f'snowdepths_first_{depth}']
        last_date = row[f'snowdepths_last_{depth}']
        
        depths['first'][str(depth)] = first_date
        depths['last'][str(depth)] = last_date
        milestones[f'{depth}cm'] = [(first_date, last_date)]
    
    # Rest of the data structure building remains the same
    seasons = {
        'aut': row['scandi_season_starts_avg_based_aut'],
        'win': row['scandi_season_starts_avg_based_win'],
        'spr': row['scandi_season_starts_avg_based_spr'],
        'sum': row['scandi_season_starts_avg_based_sum']
    }
    
    snowfalls = {
        'fst': row['snowfalls_fst'],
        'lst': row['snowfalls_lst'],
        'fst_subs': row['snowfalls_fst_subs'],
        'lst_subs': row['snowfalls_lst_subs'],
        'total': row['snowfalls_total'],
        'days_over': {
            '10': row['snowfalls_days_over_10'],
            '20': row['snowfalls_days_over_20'],
            '30': row['snowfalls_days_over_30'],
            '40': row['snowfalls_days_over_40'],
            '50': row['snowfalls_days_over_50'],
            '60': row['snowfalls_days_over_60'],
            '70': row['snowfalls_days_over_70'],
            '80': row['snowfalls_days_over_80']
        }
    }
    
    enso = {
        'strength': row['enso_strength'],
        'type': row['enso_type']
    }

    # Return the complete data structure with daily data added
    return {
        'enso': enso,
        'depths': depths,
        'milestones': milestones,
        'seasons': seasons,
        'snowfalls': snowfalls,
        'max_depth': depths['max'],
        'daily_data': daily_data  # Add daily data to the return structure
    }


# ------------------------------------------------------------------------------
# Header Text
def draw_header_text(ax, text, xy, corner=(0, 1), **style):
    """Draw text at xy = (px right, px up) from a chart corner: (0, 1) is top-left, (1, 1) is top-right."""
    return ax.annotate(text, xy=corner, xycoords='axes fraction',
                       xytext=(pxd(xy[0]), pxd(xy[1])), textcoords='offset pixels',
                       va='baseline', **style)


# ------------------------------------------------------------------------------
# JMA Attribution
def draw_attribution(fig, text, x, y):
    """Bottom-left JMA source citation and processing statement, as JMA's terms of use require."""
    fig.text(x, y, text, horizontalalignment='left', verticalalignment='bottom',
             fontsize=ATTRIBUTION_FONT_SIZE, color=COLOR_ATTRIBUTION)


# ------------------------------------------------------------------------------
# Plot Winter Seasons Only
def plot_seasons_only(winter_year, data, lang='en'):
    """
    Plot only the season blocks for a winter year with consistent dimensions.
    """
    # Get translations
    t = set_language(lang)


    season_names = t['seasons']
    date_formats = t['date_formats']
    
    # Font settings
    # (alternatives tried: 'Fira Code', 'IBM Plex Mono', 'IBM Plex Sans JP', 'Noto Sans CJK JP')
    plt.rcParams['font.family'] = 'SF Mono Square' if lang == 'en' else 'SF Mono Square'
    plt.rcParams['font.size'] = pxd(12) if lang == 'en' else pxd(12)

    # Base parameters in pixels
    FIXED_WIDTH_PX = 1525  # Fixed graph width in pixels
    SEASON_BLOCK_HEIGHT_PX = 40  # Height of season blocks in pixels
    VERTICAL_PADDING_PX = 20  # Padding above and below blocks
    FIXED_HEIGHT_PX = SEASON_BLOCK_HEIGHT_PX + VERTICAL_PADDING_PX * 2 + SEASONS_ONLY_ATTRIBUTION_PX

    # Matplotlib requires inches and DPI
    DPI = 100  # Fixed DPI
    # Convert pixels to inches for matplotlib
    width_in = pxd(FIXED_WIDTH_PX / DPI)
    height_in = pxd(FIXED_HEIGHT_PX / DPI)
    
    # Create figure with exact size
    fig = plt.figure(figsize=(width_in, height_in), dpi=DPI)
    # Strip uses the full width, above the attribution band
    band = SEASONS_ONLY_ATTRIBUTION_PX / FIXED_HEIGHT_PX
    ax = fig.add_axes([0, band, 1, 1 - band])
    
    # Date range - must match full graph
    # year = int(winter_year.split('-')[0])
    # start_date = datetime(year, 9, 1)
    # end_date = datetime(year + 1, 7, 1)
    year = int(winter_year.split('-')[0])
    start_date, end_date = adjust_date_range(year)
    ax.set_xlim(start_date, end_date)
    
    # Calculate coordinate space
    # We'll center the blocks vertically with equal padding above and below
    block_top = VERTICAL_PADDING_PX
    block_bottom = -SEASON_BLOCK_HEIGHT_PX
    ax.set_ylim(block_bottom - VERTICAL_PADDING_PX, block_top + VERTICAL_PADDING_PX)
    
    # Remove all spines
    for spine in ax.spines.values():
        spine.set_visible(False)
    
    
    # Convert dates and create season blocks
    season_dates = []
    for season in ['aut', 'win', 'spr', 'sum']:
        if seasons := data['seasons'].get(season):
            season_dates.append((season, datetime.strptime(seasons, '%Y-%m-%d')))
    season_dates.sort(key=lambda x: x[1])
    
    # Draw summer bar (spans entire width)
    ax.fill_between([start_date, end_date], [block_top, block_top], 
                    [block_bottom, block_bottom],
                    color=SEASON_COLORS['sum'], alpha=1.0, zorder=10)
    
    # Text positions - calculate relative to block
    text_y_season = block_bottom + SEASON_BLOCK_HEIGHT_PX * 0.65  # 65% from bottom
    text_y_date = block_bottom + SEASON_BLOCK_HEIGHT_PX * 0.25    # 25% from bottom
    
    # Add summer label if we have a date
    summer_dates = [d for d in season_dates if d[0] == 'sum']
    if summer_dates:
        summer_start = summer_dates[0][1]
        summer_label = summer_start + timedelta(days=2)
        summer_date = summer_start.strftime(date_formats['m_d'])

        ax.text(summer_label, text_y_season, f"{season_names['sum']}",
                horizontalalignment='left', verticalalignment='center',
                color=COLOR_SEASON_TEXT, zorder=12, size='small')

        ax.text(summer_label, text_y_date, f"{summer_date}",
                horizontalalignment='left', verticalalignment='center',
                color=COLOR_SEASON_TEXT, zorder=12, weight='bold')
    
    # Overlay other seasons
    if len(season_dates) >= 2:
        for i in range(len(season_dates)-1):
            season, start = season_dates[i]
            _, end = season_dates[i+1]
            
            if season != 'sum':
                ax.fill_between([start, end], [block_top, block_top], 
                                [block_bottom, block_bottom],
                                color=SEASON_COLORS[season], alpha=1.0, zorder=11)
                
                label_x = start + timedelta(days=2)
                season_text = season_names[season]
                date_text = start.strftime(date_formats['m_d'])

                ax.text(label_x, text_y_season, f"{season_text}",
                        horizontalalignment='left', verticalalignment='center',
                        color=COLOR_SEASON_TEXT, zorder=12, size='small')

                ax.text(label_x, text_y_date, f"{date_text}",
                        horizontalalignment='left', verticalalignment='center',
                        color=COLOR_SEASON_TEXT, zorder=12, weight='bold')

    # Draw the top border
    ax.plot([start_date, end_date], [block_top, block_top], 
            color=COLOR_BASELINE, linewidth=pxd(LW_BASELINE), zorder=100)
    
    # Draw Jan 1st tick mark
    jan_first = datetime(year + 1, 1, 1)
    ax.plot([jan_first, jan_first], [block_top, block_bottom], 
            color=COLOR_JAN1_TICK, linewidth=pxd(LW_JAN1_TICK), zorder=300, alpha=ALPHA_JAN1_TICK, 
            solid_capstyle='butt')
    
    # Remove all ticks and labels
    ax.set_xticks([])
    ax.set_yticks([])

    draw_attribution(fig, t['metadata']['attribution'], 8 / FIXED_WIDTH_PX, ATTRIBUTION_BOTTOM_PX / FIXED_HEIGHT_PX)

    return fig


# ------------------------------------------------------------------------------
# Snow Depth & Snowfall (shared by both snow depth charts)
def draw_snow_depth_and_snowfall(ax, fig, DPI, data, date_formats, markers):
    """Draw daily snowfall bars, the daily snowdepth line and the snow depth blocks, above Y=0."""

    # Plot daily snowfall as bars
    if 'daily_data' in data and not data['daily_data'].empty:
        # Extract snowfall data
        daily_data = data['daily_data']
        
        # Filter out NaN values
        valid_snowfall = daily_data.dropna(subset=['snowfall'])
        
        # Plot snowfall bars
        ax.bar(valid_snowfall['update_date'], 
            valid_snowfall['snowfall'],
            width=SNOWFALL_BAR_WIDTH,
            color=COLOR_SNOWFALL,
            alpha=1,
            zorder=5000)  # Above the background, below the milestones

        # Plot daily snowdepth as a line (same Y scale as the depth blocks)
        if DEPTH_LINE:
            ax.plot(daily_data['update_date'],
                    daily_data['snowdepth'].where(daily_data['snowdepth'] > 0),
                    color=COLOR_DEPTH_LINE,
                    linestyle='-',
                    linewidth=pxd(LW_DEPTH_LINE),
                    zorder=4000)  # Below snowfall bars, above depth blocks

        # Experimental: season-to-date cumulative snowfall, on the snowdepth Y scale (overshoots the axis)
        acc = daily_data['snowfall_season_acc_sofar']
        ax.plot(daily_data['update_date'], acc.where(acc > 0),
                color=COLOR_SNOWFALL_ACC_LINE, linewidth=pxd(LW_SNOWFALL_ACC_LINE), zorder=10000)  # Above everything

        # Label the day the cumulative line goes off-chart, right-aligned just left of the line
        over_top = daily_data[acc > RANGE_END]
        if not over_top.empty:
            over_date = over_top['update_date'].iloc[0]

            # Tick and label sit just below the top of the chart, clear of the top grid line
            tick_y = RANGE_END - ACC_EXIT_DROP

            # Line's date at the label's bottom edge, so the label clears the (rising) line
            label_x = daily_data[acc > tick_y - 40]['update_date'].iloc[0] - timedelta(days=6)

            # Dotted tick from where the line crosses tick_y (interpolated between the two days)
            #   leftwards, stopping short of the label
            i = daily_data.index.get_loc(daily_data[acc > tick_y].index[0])
            prev_date, prev_acc = daily_data['update_date'].iloc[i - 1], acc.iloc[i - 1]
            cross_date = daily_data['update_date'].iloc[i]
            tick_x = prev_date + (cross_date - prev_date) * (tick_y - prev_acc) / (acc.iloc[i] - prev_acc)
            ax.plot([label_x + timedelta(days=2), tick_x], [tick_y, tick_y],
                    color=COLOR_SNOWFALL_ACC_EXIT_MARKER, linewidth=pxd(LW_MAX_DEPTH_TICK),
                    linestyle=':', zorder=10000, clip_on=False)

            # Top of the label lines up with the tick
            ax.text(label_x, tick_y, over_date.strftime(date_formats['m_d']),
                    horizontalalignment='right', verticalalignment='top',
                    color=COLOR_SNOWFALL_ACC_EXIT_LABEL, weight='bold', zorder=10000)
            ax.text(label_x, tick_y - 20, f"{markers['acc_exit']} {RANGE_END} cm",
                    horizontalalignment='right', verticalalignment='top',
                    color=COLOR_SNOWFALL_ACC_EXIT_LABEL, size='small', zorder=10000)

        # Mark the season's max snowdepth (first day it was reached)
        snowdepth = daily_data['snowdepth']
        if snowdepth.max() > 0:
            peak = daily_data.loc[snowdepth.idxmax()]
            peak_date, peak_depth = peak['update_date'], peak['snowdepth']
            tick_top = peak_depth + MAX_DEPTH_TICK_HEIGHT
            ax.plot([peak_date, peak_date], [peak_depth, tick_top],
                    color=COLOR_DEPTH_MAX_MARKER, linewidth=pxd(LW_MAX_DEPTH_TICK),
                    linestyle=':', zorder=4000, clip_on=False)
            # Season still in progress (no "fin" date yet): the max is only the max so far
            caption = markers['max_depth_so_far' if data['depths']['fin'] is None else 'max_depth']
            # Label laid out like the "fin" marker, left-aligned from the top of the tick:
            #   bold date, then "Max snow depth" with a bold value
            ax.text(peak_date, tick_top + 26, peak_date.strftime(date_formats['m_d']),
                    horizontalalignment='left', verticalalignment='bottom',
                    color=COLOR_DEPTH_MAX_MARKER, weight='bold', zorder=4000)
            caption_text = ax.text(peak_date, tick_top + 6, f"{caption} ",
                    horizontalalignment='left', verticalalignment='bottom',
                    color=COLOR_DEPTH_MAX_MARKER, size='small', zorder=4000)
            ax.annotate(f"{int(peak_depth)} cm", xy=(1, 0), xycoords=caption_text,
                    horizontalalignment='left', verticalalignment='bottom',
                    color=COLOR_DEPTH_MAX_MARKER, size='small', weight='bold', zorder=4000)


    # Draw snow depth blocks
    # depths = [500, 400, 300, 200, 100]  # Order matters for stacking
    depths = list(range(RANGE_END - RANGE_STEP, RANGE_START - RANGE_STEP, -RANGE_STEP))  # Generate depths in reverse order
    # print(f"Depths: {depths}")
    colors = [COLOR_DEPTH_BLOCK] * len(depths)
    
    # Draw snow depth blocks
    for i, (depth, color) in enumerate(zip(depths, colors)):
        if data['milestones'][f'{depth}cm'][0][0] is not None:
            start_date = datetime.strptime(data['milestones'][f'{depth}cm'][0][0], '%Y-%m-%d')
            end_date = datetime.strptime(data['milestones'][f'{depth}cm'][0][1], '%Y-%m-%d')
            
            # base_zorder = (8-i) * 100  # Higher depth blocks get lower base zorder
            base_zorder = (len(depths) - i) * 5  # Higher depth blocks get lower base zorder
            
            # Draw borders and fills as before...
            trans = transforms.ScaledTranslation(0, 1/DPI, fig.dpi_scale_trans)
            line_trans = ax.transData + trans
            ax.plot([start_date, end_date], [depth, depth], color=COLOR_DEPTH_BLOCK_EDGE, 
                   linewidth=pxd(LW_DEPTH_BLOCK_EDGE), zorder=base_zorder + 1, transform=line_trans)

            trans = transforms.ScaledTranslation(-1/DPI, 0, fig.dpi_scale_trans)
            line_trans = ax.transData + trans
            ax.plot([start_date, start_date], [0, depth], color=COLOR_DEPTH_BLOCK_EDGE, 
                   linewidth=pxd(LW_DEPTH_BLOCK_EDGE), zorder=base_zorder + 1, transform=line_trans)

            trans = transforms.ScaledTranslation(1/DPI, 0, fig.dpi_scale_trans)
            line_trans = ax.transData + trans
            ax.plot([end_date, end_date], [0, depth], color=COLOR_DEPTH_BLOCK_EDGE, 
                   linewidth=pxd(LW_DEPTH_BLOCK_EDGE), zorder=base_zorder + 1, transform=line_trans)

            ax.fill_between([start_date, end_date], [depth, depth], [0, 0], 
                          color=color, alpha=1, zorder=base_zorder + 2)

            # Add start and end date labels for each block
            start_label = start_date.strftime(date_formats['m_d'])
            end_label = end_date.strftime(date_formats['m_d'])
            
            # Start date: 2 days left, 5px up, right aligned
            ax.text(start_date - timedelta(days=2), depth + 5, start_label,
                   horizontalalignment='right', verticalalignment='bottom',
                   color=COLOR_DEPTH_LABEL, size='x-small', zorder=base_zorder + 3)
            
            # End date: 2 days right, 5px up, left aligned
            ax.text(end_date + timedelta(days=2), depth + 5, end_label,
                   horizontalalignment='left', verticalalignment='bottom',
                   color=COLOR_DEPTH_LABEL, size='x-small', zorder=base_zorder + 3)

            # # DEPRECATED (for now): Label using the reference point       
            # # (needed label_x and block_count, removed when this helper was extracted; see git history)
            # # Label using the reference point
            # # Draw small line above label (except for first actual block)
            # if block_count > 0:  # If not the first block we've drawn
            #     # Line should be same color/width as borders
            #     # Position it 10px above the text which is at depth-10
            #     line_y = depth + 1  # text is at depth-10, so line goes 10px above that
                
            #     # Draw a short line (e.g., 10px wide centered on the label position)
            #     line_start = label_x - timedelta(days=7)  # Adjust days to control line width
            #     line_end = label_x + timedelta(days=7)
                
            #     ax.plot([line_start, line_end], [line_y, line_y], 
            #            color='#999999', linewidth=1, zorder=1000)  # Just below label zorder
            
            #     # Draw label with background
            #     ax.text(label_x, depth-10, f'{depth}cm',
            #            horizontalalignment='center', verticalalignment='top',
            #            color='#999999',
            #            bbox=dict(
            #             facecolor='#e6e6e6', 
            #             edgecolor='none', 
            #             pad=6
            #             ),
            #            zorder=990)

            # else:
            #     # First block label without background
            #     ax.text(label_x, depth-10, f'{depth}cm',
            #            horizontalalignment='center', verticalalignment='top',
            #            color='#999999',
            #            zorder=1000)


# ------------------------------------------------------------------------------
# Plot Winter Snow Depth (both snow depth charts, with or without temperatures)
def plot_snow_chart(winter_year, data, lang='en', temps=False):
    """
    Plot a winter's snow depth, snowfall, seasons and markers.

    Args:
        winter_year (str): The winter season in format 'YYYY-YY'
        data (dict): The data structure containing winter season information
        lang (str): Language code ('en' or 'ja')
        temps (bool): Draw the taller seasons band with the temperature curve ("full" chart)

    Returns:
        matplotlib.figure.Figure: The created figure
    """
    layout = LAYOUTS['full' if temps else 'no_temps']

    # Get translations for selected language
    t = set_language(lang)
    metadata = t['metadata']
    season_names = t['seasons']
    date_formats = t['date_formats']
    snowfall_markers = t['markers']

    # Font settings
    # (alternatives tried: 'Fira Code', 'IBM Plex Mono', 'IBM Plex Sans JP', 'Noto Sans CJK JP')
    plt.rcParams['font.family'] = 'SF Mono Square' if lang == 'en' else 'SF Mono Square'
    plt.rcParams['font.size'] = pxd(12) if lang == 'en' else pxd(12)

    # Chart regions, in chart units (Y=0 is the top of the seasons band)
    season_top = 0
    season_bottom = layout['season_bottom']
    SEASON_BLOCK_HEIGHT_PX = season_top - season_bottom

    # Fixed dimensions for all graphs
    FIXED_WIDTH_PX = 1525  # 305 days * 5px per day
    FIXED_HEIGHT_PX = RANGE_END - layout['y_min']
    DPI = 100

    # Convert to inches for matplotlib
    width_in = pxd(FIXED_WIDTH_PX / DPI)
    height_in = pxd(FIXED_HEIGHT_PX / DPI)

    # Create figure with exact size
    fig = plt.figure(figsize=(width_in, height_in), dpi=DPI)
    ax = fig.add_subplot(111)

    # Calculate date range for this specific winter
    year = int(winter_year.split('-')[0])
    start_date, end_date = adjust_date_range(year)

    # Set axis limits
    ax.set_xlim(start_date, end_date)
    ax.set_ylim(layout['y_min'], RANGE_END)

    # Set up grid
    ax.grid(True, linestyle='--', color=COLOR_GRID, alpha=ALPHA_GRID, linewidth=pxd(LW_GRID), zorder=10)
    major_locator = mdates.MonthLocator()
    minor_locator = mdates.DayLocator()
    ax.xaxis.set_major_locator(major_locator)
    ax.xaxis.set_minor_locator(minor_locator)

    draw_snow_depth_and_snowfall(ax, fig, DPI, data, date_formats, snowfall_markers)


    # Seasons Band -------------------------------------------------------------
    seasons = data['seasons']

    # Convert dates and create season blocks
    season_dates = []
    for season in ['aut', 'win', 'spr', 'sum']:
        if seasons[season]:
            season_dates.append((season, datetime.strptime(seasons[season], '%Y-%m-%d')))
    season_dates.sort(key=lambda x: x[1])

    full_start = datetime(year, 9, 1)     # September 1st
    full_end = datetime(year + 1, 7, 1)   # July 1st next year
    text_y_season, text_y_date = layout['season_label_y']

    # Draw complete summer bar first (spans entire width)
    ax.fill_between([full_start, full_end], [season_top, season_top], [season_bottom, season_bottom],
                    color=SEASON_COLORS['sum'], alpha=1.0, zorder=10)

    # Add summer label - only if we have a summer start date
    summer_dates = [d for d in season_dates if d[0] == 'sum']
    if summer_dates:
        summer_start = summer_dates[0][1]
        summer_label = summer_start + timedelta(days=2)
        summer_date = summer_start.strftime(date_formats['m_d'])

        ax.text(summer_label, text_y_season, f"{season_names['sum']}",
                horizontalalignment='left', verticalalignment='center',
                color=COLOR_SEASON_TEXT, zorder=12, size='small')

        ax.text(summer_label, text_y_date, f"{summer_date}",
                horizontalalignment='left', verticalalignment='center',
                color=COLOR_SEASON_TEXT, zorder=12, weight='bold')

    # Then overlay other seasons where we have dates
    if len(season_dates) >= 2:  # Need at least 2 dates to draw blocks
        for i in range(len(season_dates)-1):
            season, start = season_dates[i]
            _, end = season_dates[i+1]

            if season != 'sum':  # Skip summer as it's already drawn
                ax.fill_between([start, end], [season_top, season_top], [season_bottom, season_bottom],
                              color=SEASON_COLORS[season], alpha=1.0, zorder=11)

                # Add season label at start of block with date
                label_x = start + timedelta(days=2)  # 10px offset
                season_text = season_names[season]
                date_text = start.strftime(date_formats['m_d'])

                ax.text(label_x, text_y_season, f"{season_text}",
                        horizontalalignment='left', verticalalignment='center',
                        color=COLOR_SEASON_TEXT, zorder=12, size='small')

                ax.text(label_x, text_y_date, f"{date_text}",
                        horizontalalignment='left', verticalalignment='center',
                        color=COLOR_SEASON_TEXT, zorder=12, weight='bold')

    # Draw the top border for the summer block
    ax.plot([full_start, full_end], [season_top, season_top], color=COLOR_BASELINE, linewidth=LW_BASELINE, zorder=100)


    # Temperature Overlay On Seasons Band ("full" chart only) ------------------
    if temps and 'daily_data' in data and not data['daily_data'].empty:
        valid_temp = data['daily_data'].dropna(subset=['temp_avg_7dcra'])

        if not valid_temp.empty:
            # Temperature range shown in the seasons band
            TEMP_MAX = 20                            # Maximum temperature (°C)
            TEMP_MIN = -20                           # Minimum temperature (°C)
            TEMP_RANGE = TEMP_MAX - TEMP_MIN         # Temperature range for scaling

            # Function to map temperature values to the season block area
            def temp_to_y(temp):
                # Normalize temperature to 0-1 range within TEMP_MIN to TEMP_MAX
                norm_temp = (temp - TEMP_MIN) / TEMP_RANGE
                # Map to season block area (bottom to top)
                return season_bottom + norm_temp * SEASON_BLOCK_HEIGHT_PX

            # Extract data for easier processing
            dates = valid_temp['update_date'].tolist()
            temps_7d = valid_temp['temp_avg_7dcra'].tolist()
            y_values = [temp_to_y(temp) for temp in temps_7d]

            # Identify where temperature crosses zero
            # and create segments with appropriate colors
            above_segments = []  # Will hold red segments
            below_segments = []  # Will hold blue segments

            # Process the data to find segments and zero-crossings
            for i in range(len(dates) - 1):
                date1, date2 = dates[i], dates[i+1]
                temp1, temp2 = temps_7d[i], temps_7d[i+1]
                y1, y2 = y_values[i], y_values[i+1]

                # Check if we cross zero between these points
                if (temp1 > 0 and temp2 <= 0) or (temp1 <= 0 and temp2 > 0):
                    # Crossing occurs - calculate exact crossing point
                    if temp2 != temp1:  # Avoid division by zero
                        frac = -temp1 / (temp2 - temp1)
                        delta = (date2 - date1).total_seconds()
                        crossing_date = date1 + timedelta(seconds=delta * frac)
                        crossing_y = y1 + (y2 - y1) * frac

                        # Create segments to and from the crossing point
                        if temp1 > 0:
                            above_segments.append((date1, crossing_date, y1, crossing_y))
                            below_segments.append((crossing_date, date2, crossing_y, y2))
                        else:
                            below_segments.append((date1, crossing_date, y1, crossing_y))
                            above_segments.append((crossing_date, date2, crossing_y, y2))
                else:
                    # No crossing - add the whole segment to the appropriate list
                    if temp1 > 0 and temp2 > 0:
                        above_segments.append((date1, date2, y1, y2))
                    else:
                        below_segments.append((date1, date2, y1, y2))

            # Plot each segment with the appropriate color
            for d1, d2, y1, y2 in above_segments:
                ax.plot([d1, d2], [y1, y2], color=COLOR_TEMP_WARM, linewidth=pxd(LW_TEMP_LINE), alpha=1, zorder=20, solid_joinstyle='round')

            for d1, d2, y1, y2 in below_segments:
                ax.plot([d1, d2], [y1, y2], color=COLOR_TEMP_COLD, linewidth=pxd(LW_TEMP_LINE), alpha=1, zorder=20, solid_joinstyle='round')

            # Add 0°C reference line exactly in the middle of the season blocks
            zero_y = temp_to_y(0)
            ten_y = temp_to_y(10)
            ten_m_y = temp_to_y(-10)
            ax.axhline(y=zero_y, color=COLOR_TEMP_REF_LINE, linestyle='-', linewidth=pxd(LW_TEMP_REF_LINE), alpha=ALPHA_TEMP_REF_LINE, zorder=19)
            ax.axhline(y=ten_y, color=COLOR_TEMP_REF_LINE, linestyle='-', linewidth=pxd(LW_TEMP_REF_LINE), alpha=ALPHA_TEMP_REF_LINE, zorder=19)
            ax.axhline(y=ten_m_y, color=COLOR_TEMP_REF_LINE, linestyle='-', linewidth=pxd(LW_TEMP_REF_LINE), alpha=ALPHA_TEMP_REF_LINE, zorder=19)

            # Create a separate coordinate system just for temperature
            ax_temp = plt.axes([0.1, 0, 0.8, 1], frameon=False)
            ax_temp.patch.set_visible(False)
            ax_temp.xaxis.set_visible(False)

            # Position the y-axis at the right edge
            ax_temp.spines['right'].set_position(('outward', 5))

            # Only show the right spine
            ax_temp.spines['left'].set_visible(False)
            ax_temp.spines['top'].set_visible(False)
            ax_temp.spines['bottom'].set_visible(False)

            # Set the temperature axis range to exactly correspond to the temperature values
            ax_temp.set_ylim(TEMP_MIN, TEMP_MAX)

            # Calculate the y-positions in the new axes corresponding to the season block area
            # Convert from data coordinates to normalized figure coordinates
            season_bottom_norm = ax.transData.transform((0, season_bottom))[1] / fig.get_figheight() / DPI
            season_top_norm = ax.transData.transform((0, season_top))[1] / fig.get_figheight() / DPI

            # Set the position and height of the temperature axis to match the season blocks
            ax_temp.set_position([
                0.8756,  # x position (right side)
                season_bottom_norm,  # y position (bottom of season blocks)
                0.02,  # width
                season_top_norm - season_bottom_norm  # height matching season blocks
            ])

            # Set the ticks
            ax_temp.set_yticks([-10, 0, 10])

            # Style just the tick marks to be grey
            ax_temp.tick_params(axis='y', colors=COLOR_TEMP_AXIS, length=4, direction='out')

            # Remove existing labels first
            ax_temp.set_yticklabels([])

            # Special Strings
            DEGREE_C = "°C" if lang == 'en' else "℃"

            # Manually add text objects at the correct positions
            for i, (pos, label, color) in enumerate([
                (-10, f"-10 {DEGREE_C}", COLOR_TEMP_COLD),
                (0, f"  0 {DEGREE_C}", COLOR_TEMP_AXIS),
                (10, f"+10 {DEGREE_C}", COLOR_TEMP_WARM)
            ]):
                ax_temp.text(
                    x=1.65,  # This is the default position for right-aligned tick labels
                    y=pos - 0.2,
                    s=label,
                    transform=ax_temp.get_yaxis_transform(),
                    va='center',
                    ha='left',
                    color=color,
                    fontsize=pxd(12)
                )

            # Set axis position
            ax_temp.yaxis.tick_right()
            ax_temp.yaxis.set_ticks_position('right')
            ax_temp.yaxis.set_label_position("left")


    # First/Last Snowfall Dates ------------------------------------------------
    # Draw snowfall date markers
    snowfalls = data['snowfalls']
    markers_y_top, markers_y_bot, markers_subs_y_bot = layout['markers_y']
    label_offset = -10      # Additional offset for labels
    label_exp_offset = -20  # Additional offset for expanded labels

    if snowfalls['fst'] is not None:
        first_snow = datetime.strptime(snowfalls['fst'], '%Y-%m-%d')
        ax.plot([first_snow, first_snow], [markers_y_top, markers_y_bot],
                color=COLOR_SNOWFALL_MARKER, linewidth=pxd(LW_MARKER), zorder=-300,
                solid_capstyle='butt')
        ax.text(first_snow, markers_y_bot + label_offset,
                first_snow.strftime(date_formats['m_d']),
                horizontalalignment='right', verticalalignment='top', zorder=-300,
                color=COLOR_SNOWFALL_MARKER, weight='bold')
        ax.text(first_snow, markers_y_bot + label_offset + label_exp_offset,
                snowfall_markers['fst'],
                horizontalalignment='right', verticalalignment='top', zorder=-300,
                color=COLOR_SNOWFALL_MARKER, size='small')

    if snowfalls['fst_subs'] is not None:
        first_subs = datetime.strptime(snowfalls['fst_subs'], '%Y-%m-%d')
        ax.plot([first_subs, first_subs], [markers_y_top, markers_subs_y_bot],
                color=COLOR_SNOWFALL_SUBS_MARKER, linewidth=pxd(LW_MARKER), zorder=-300,
                solid_capstyle='butt')
        ax.text(first_subs, markers_subs_y_bot + label_offset,
                first_subs.strftime(date_formats['m_d']),
                horizontalalignment='right', verticalalignment='top', zorder=-300,
                color=COLOR_SNOWFALL_SUBS_MARKER, weight='bold')
        ax.text(first_subs, markers_subs_y_bot + label_offset + label_exp_offset,
                snowfall_markers['fst_subs'],
                horizontalalignment='right', verticalalignment='top', zorder=-300,
                color=COLOR_SNOWFALL_SUBS_MARKER, size='small')

    if snowfalls['lst_subs'] is not None:
        last_subs = datetime.strptime(snowfalls['lst_subs'], '%Y-%m-%d')
        ax.plot([last_subs, last_subs], [markers_y_top, markers_subs_y_bot],
                color=COLOR_SNOWFALL_SUBS_MARKER, linewidth=pxd(LW_MARKER), zorder=-300,
                solid_capstyle='butt')
        ax.text(last_subs, markers_subs_y_bot + label_offset,
                last_subs.strftime(date_formats['m_d']),
                horizontalalignment='right' if is_after_month_day(last_subs,5,17) else 'left',
                verticalalignment='top', zorder=-300,
                color=COLOR_SNOWFALL_SUBS_MARKER, weight='bold')
        ax.text(last_subs, markers_subs_y_bot + label_offset + label_exp_offset,
                snowfall_markers['lst_subs'],
                horizontalalignment='right' if is_after_month_day(last_subs,5,17) else 'left',
                verticalalignment='top', zorder=-300,
                color=COLOR_SNOWFALL_SUBS_MARKER, size='small')

    if snowfalls['lst'] is not None:
        last_snow = datetime.strptime(snowfalls['lst'], '%Y-%m-%d')
        ax.plot([last_snow, last_snow], [markers_y_top, markers_y_bot],
                color=COLOR_SNOWFALL_MARKER, linewidth=pxd(LW_MARKER), zorder=-300,
                solid_capstyle='butt')
        ax.text(last_snow, markers_y_bot + label_offset,
                last_snow.strftime(date_formats['m_d']),
                horizontalalignment='left', verticalalignment='top', zorder=-300,
                color=COLOR_SNOWFALL_MARKER, weight='bold')
        ax.text(last_snow, markers_y_bot + label_offset + label_exp_offset,
                snowfall_markers['lst'],
                horizontalalignment='left', verticalalignment='top', zorder=-300,
                color=COLOR_SNOWFALL_MARKER, size='small')


    # Snowdepth Fin ------------------------------------------------------------
    # Draw final snow date marker
    if data['depths']['fin'] is not None:
        final_snow = datetime.strptime(data['depths']['fin'], '%Y-%m-%d')
        fin_markers_y_bot = 0      # Start at y=0
        fin_markers_y_top = 36    # Extend up

        # Draw dotted line
        ax.plot([final_snow, final_snow], [fin_markers_y_bot, fin_markers_y_top],
                color=COLOR_DEPTH_FIN_MARKER, linewidth=pxd(LW_MAX_DEPTH_TICK), zorder=300,
                linestyle=':', solid_capstyle='butt')

        # Add label
        ax.text(final_snow + timedelta(days=2), fin_markers_y_top - 14,
                final_snow.strftime(date_formats['m_d']),
                horizontalalignment='left', verticalalignment='bottom',
                color=COLOR_DEPTH_FIN_MARKER, weight='bold')
        ax.text(final_snow + timedelta(days=2), fin_markers_y_top - 34,
                snowfall_markers['fin'],
                horizontalalignment='left', verticalalignment='bottom',
                color=COLOR_DEPTH_FIN_MARKER, size='small')


    # X Axis Spine & Ticks -----------------------------------------------------
    # Move the bottom spine to under the Seasons
    ax.spines['bottom'].set_position(layout['x_spine'])
    ax.spines['bottom'].set_zorder(1000)  # Move to front

    # For the x-axis ticks
    ax.xaxis.set_major_formatter(mdates.DateFormatter(date_formats['m']))
    ax.xaxis.set_major_locator(mdates.MonthLocator(bymonthday=15))
    # Get the labels and convert to lowercase
    ticks = ax.get_xticks()
    ax.set_xticks(ticks)
    ax.set_xticklabels([ax.xaxis.get_major_formatter().format_data(tick).lower() for tick in ticks])

    # Disable x-axis grid lines because they would be rendered in the middle of the months.
    # We instead extend the month ticks as vertical grid lines manually below.
    ax.xaxis.grid(False)

    # xaxis tick labels
    # centered on the month
    ax.xaxis.set_major_locator(mdates.MonthLocator(bymonthday=15))
    ax.xaxis.set_minor_locator(mdates.MonthLocator())

    ax.tick_params(axis='x', which='major', length=0, pad=pxd(10), labelcolor=COLOR_X_AXIS, labelsize='small')
    ax.tick_params(axis='x', which='minor', length=pxd(10), color=COLOR_X_AXIS)
 
    # Extend the month ticks up as grid lines, from the seasons band to the top (same style as the Y grid)
    ax.vlines(ax.xaxis.get_minorticklocs()[1:-1], season_top, RANGE_END, linestyle='--', color=COLOR_X_GRID,
              alpha=ALPHA_X_GRID, linewidth=pxd(LW_GRID), zorder=1)

    # Add bbox styling to the tick labels
    for label in ax.get_xticklabels():
        bbox = dict(
            facecolor=COLOR_X_AXIS_TICK_LABEL_BG,
            edgecolor='none',       # removes the border
            alpha=1,                # adjust transparency as needed
            pad=pxd(4)              # adjust padding as needed
        )
        label.set(bbox=bbox)

    # Draw Jan 1st tick mark
    jan_first = datetime(year + 1, 1, 1)  # January 1st of the winter year
    ax.plot([jan_first, jan_first], [season_top, layout['jan1_tick_bottom']],
            color=COLOR_JAN1_TICK, linewidth=pxd(LW_JAN1_TICK), zorder=300, alpha=ALPHA_JAN1_TICK,
            solid_capstyle='butt')  # Use butt capstyle for sharp ends
    ax.plot([jan_first, jan_first], [layout['jan1_tick_bottom'], layout['jan1_axis_tick_bottom']],
            color=COLOR_JAN1_TICK_AXIS, linewidth=pxd(LW_JAN1_TICK), zorder=300, alpha=ALPHA_JAN1_TICK_AXIS,
            solid_capstyle='butt')  # Use butt capstyle for sharp ends


    # Other Axis Options -------------------------------------------------------
    # Remove the top and left spines
    ax.spines['top'].set_visible(False)
    ax.spines['left'].set_visible(False)

    # Set Y Axis Ticket, on right side
    # Move y-axis ticks and labels to the right side
    ax.yaxis.tick_right()
    ax.yaxis.set_label_position("left")
    ax.tick_params(axis='y', colors=COLOR_Y_AXIS)
    ax.yaxis.label.set_color(COLOR_Y_AXIS)
    # Set Y axis spine and ticks to end at 0
    ax.spines['right'].set_bounds(0, RANGE_END)
    ax.spines['right'].set_visible(True)
    ax.spines['right'].set_color(COLOR_Y_AXIS)
    ax.yaxis.set_ticks_position('right')
    ax.yaxis.set_ticks(range(0, RANGE_END + 1, RANGE_STEP * 2))

    # Set Y axis grid lines color
    ax.yaxis.grid(True, color=COLOR_Y_GRID, alpha=ALPHA_Y_GRID, zorder=0)



    # TITLE & METADATA ---------------------------------------------------------

    # Location, title and ENSO phase, each placed independently (see HEADER_*_XY)
    title = f"{season_names['win']} {winter_year}"
    draw_header_text(ax, metadata['location'], HEADER_LOCATION_XY, fontsize=pxd(14))
    draw_header_text(ax, title, HEADER_TITLE_XY, fontsize=pxd(16), fontweight='bold')
    draw_header_text(ax, enso_label(data['enso'], t), HEADER_ENSO_XY, fontsize=pxd(14),
                     color=ENSO_COLORS.get(data['enso']['type'], COLOR_ENSO_NEUTRAL))

    # Total snowfall: bold value right-aligned, with its label just to the left of it
    total_snow = int(data["snowfalls"]["total"]) if data["snowfalls"]["total"] is not None else 0
    total_value = draw_header_text(ax, f'{total_snow} cm', HEADER_SNOWFALL_XY, corner=(1, 1), ha='right',
                                   fontsize=pxd(13), weight='bold', color=COLOR_SNOWFALL_TOTAL)
    ax.annotate(f'{metadata["total_snowfall"]} ', xy=(0, 0), xycoords=total_value,
                ha='right', va='bottom', fontsize=pxd(13), color=COLOR_SNOWFALL_TOTAL)

    # JMA attribution, bottom-left, aligned with the chart's left edge
    draw_attribution(fig, metadata['attribution'], ax.get_position().x0, ATTRIBUTION_BOTTOM_PX / FIXED_HEIGHT_PX)

    return fig


# ------------------------------------------------------------------------------
# Process All Winters
def process_all_winters(output_dir, db_path, specific_winters=None, viz_types=None):
    """
    Process all winter years from the SQLite database and generate visualizations.
    
    Args:
        output_dir (str): Directory to save the output images
        db_path (str): Path to the SQLite database file
    """
    conn = db_connect(db_path)
    if not conn:
        print("Failed to connect to database")
        return
    
    query = "SELECT season FROM sukayu_winters ORDER BY season"
    results = db_query(query, conn)
    conn.close()
    
    if results is None or results.empty:
        print("❌ No winter seasons found in the database")
        return
    
    # Extract winter years from results
    all_winter_years = results['season'].tolist()
    
    # Use specific winters if provided, otherwise use all
    winter_years = specific_winters if specific_winters else all_winter_years

    # Default visualization types if not specified
    viz_types = viz_types if viz_types else ['full']

    for winter_year in winter_years:

        # Print diagnostic information
        print(f"\n______________________________________\n\nYEAR: {winter_year}")

        data = load_winter_data(winter_year, db_path)
        
        if data is None:
            print(f"No data found for winter year: {winter_year}, skipping...")
            continue

        for lang in LANGS:

            if lang == 'en':
                flag = '🇬🇧 '
                lang_full = 'ENGLISH'
            elif lang == 'ja':
                flag = '🇯🇵 '
                lang_full = 'JAPANESE'

            print(f"\n{flag} — {lang_full}")

            # - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - 
            if 'full' in viz_types:
                fig = plot_snow_chart(winter_year, data, lang, temps=True)
                
                # Compose filename
                output_file = f"{output_dir}/{lang}/full/{winter_year}.png"
                os.makedirs(os.path.dirname(output_file), exist_ok=True)
                
                fig.savefig(output_file, 
                    dpi=100,
                    bbox_inches=None,  # Do NOT use 'tight' - it can change dimensions
                    pad_inches=0)

                plt.close(fig)
                
                print(f"✔︎ Generated snowdepth_snowfall_seasons_temps: {output_file}")
            
            # - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - 
            if 'no_temps' in viz_types:
                fig = plot_snow_chart(winter_year, data, lang)
                
                # Compose filename
                output_file = f"{output_dir}/{lang}/no_temps/{winter_year}.png"
                os.makedirs(os.path.dirname(output_file), exist_ok=True)
                
                fig.savefig(output_file, 
                    dpi=100,
                    bbox_inches=None,  # Do NOT use 'tight' - it can change dimensions
                    pad_inches=0)

                plt.close(fig)
                
                print(f"✔︎ Generated snowdepth_snowfall_seasons: {output_file}")
            
            # - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - 
            if 'seasons_only' in viz_types:
                fig_seasons = plot_seasons_only(winter_year, data, lang)
                
                # Compose filename
                output_file_seasons = f"{output_dir}/{lang}/seasons_only/{winter_year}.png"
                os.makedirs(os.path.dirname(output_file_seasons), exist_ok=True)
                
                fig_seasons.savefig(output_file_seasons, 
                    dpi=100,
                    bbox_inches=None,  # Do NOT use 'tight' - it can change dimensions
                    pad_inches=0)
                
                plt.close(fig_seasons)
                
                print(f"✔︎ Generated seasons_only: {output_file_seasons}")


# ------------------------------------------------------------------------------
# Video Creation
# def create_video_from_pngs_x(input_pattern, output_file, frame_duration=1):
#     """
#     Create video from PNG files.
#     input_pattern: Path pattern for input files, e.g., "../outputs/figures/*.en.png"
#     output_file: Path for output video file, e.g., "../outputs/figures/animation.mp4"
#     frame_duration: How long each frame should show (in seconds)
#     """
#     ffmpeg_cmd = [
#         'ffmpeg',
#         '-y',  # Overwrite output file if it exists
#         '-framerate', f'1/{frame_duration}',  # One frame every 2 seconds
#         '-pattern_type', 'glob',
#         '-i', input_pattern,
#         '-c:v', 'libx264',  # Use H.264 codec
#         '-pix_fmt', 'yuv420p',  # Required for compatibility
#         '-vf', 'scale=trunc(iw/2)*2:trunc(ih/2)*2,fps=30',  # Output video framerate
#         output_file
#     ]
    
#     try:
#         subprocess.run(ffmpeg_cmd, check=True)
#         print(f"- Video created successfully: {output_file}\n")
#     except subprocess.CalledProcessError as e:
#         print(f"❌ Error creating video: {e}\n\n")

def create_video_from_pngs(input_pattern, output_file, still_duration=1, crossfade_duration=4, framerate=24):
    """
    Create video from PNG files with crossfades between images.
    Uses a two-pass approach that's highly reliable.
    
    input_pattern: Path pattern for input files, e.g., "../outputs/figures/*.png"
    output_file: Path for output video file, e.g., "../outputs/figures/animation.mp4"
    still_duration: How long each frame should show completely (in seconds)
    crossfade_duration: Duration of crossfade transition (in seconds)
    """
    import glob
    import os
    import subprocess
    
    # Get all PNG files matching the pattern
    png_files = sorted(glob.glob(input_pattern))
    if not png_files:
        print(f"❌ No files found matching pattern: {input_pattern}")
        return
    
    # Step 1: Create a video with all images showing for the correct duration
    base_video = f"{os.path.splitext(output_file)[0]}_base.mp4"
    
    base_cmd = [
        'ffmpeg',
        '-y',                  # Overwrite output
        '-framerate', f'1/{still_duration}',  # One frame every still_duration seconds
        '-pattern_type', 'glob',
        '-i', input_pattern,
        '-vf', 'scale=trunc(iw/2)*2:trunc(ih/2)*2',  # Ensure even dimensions
        '-c:v', 'libx264',     # Codec
        '-pix_fmt', 'yuv420p', # Pixel format
        '-r', str(framerate),  # Output framerate
        base_video             # Output file
    ]
    
    try:
        subprocess.run(base_cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        # Step 2: Calculate frames to interpolate based on desired crossfade duration
        # Since interp_end is in frames, not seconds, we convert
        frames_to_interpolate = min(int(crossfade_duration * framerate), 255)

        # Step 3: Add crossfade effect to the base video
        final_cmd = [
            'ffmpeg',
            '-y',               # Overwrite output
            '-i', base_video,   # Input video
            '-vf', f'tblend=all_mode=average,framerate={framerate}:interp_start=0:interp_end={frames_to_interpolate}:scene=100',
            '-c:v', 'libx264',  # Codec
            '-pix_fmt', 'yuv420p',
            '-movflags', '+faststart',
            output_file         # Final output
        ]
        
        subprocess.run(final_cmd, check=True)
        print(f"- Video created successfully: {output_file}")
    except subprocess.CalledProcessError as e:
        print(f"❌ Error creating video: {e}\n")
    finally:
        # Clean up temporary file
        if os.path.exists(base_video):
            os.remove(base_video)


# ==============================================================================
# MAIN SCRIPT
if __name__ == "__main__":
    # Parse command-line arguments
    args = parse_arguments()
    
    # Set variables based on parsed arguments
    output_dir = args.output_dir
    db_path = args.db_path
    
    # Override the global LANGS variable with the command-line specified languages
    LANGS = args.languages
    DEPTH_LINE = args.depth_line
    
    # Create output directories if they don't exist
    viz_types = []
    if args.full:
        viz_types.append('full')
    if args.no_temps:
        viz_types.append('no_temps')
    if args.seasons_only:
        viz_types.append('seasons_only')
    
    for lang in LANGS:
        for viz_type in viz_types:
            os.makedirs(f"{output_dir}/{lang}/{viz_type}", exist_ok=True)
    
    # Process the winter data with specific options if not only generating videos
    if not args.only_video:
        process_all_winters(output_dir, db_path, args.winters, viz_types)
    else:
        print("Skipping image generation as --only-video was specified")
    
    # Create videos if requested
    if args.video or args.only_video:
        print("\nCreating videos from PNG files...\n")
        for lang in LANGS:
            print(f"\n🌐 Language: {lang}\n")
            for viz_type in viz_types:
                print(f"📊 Visualization Type: {viz_type}")
                input_pattern = f"{output_dir}/{lang}/{viz_type}/*.png"
                output_video = f"{output_dir}/{lang}/{viz_type}/winters.mp4"
                create_video_from_pngs(input_pattern, output_video, args.frame_duration)
                print(f"✔︎ Created video: {output_video}")