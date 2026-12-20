# ! Just Run Data Operations

run-data: fetch-enso process-data

fetch-db:
    scripts/FetchDB/FetchDB.sh

fetch-enso:
    uv run scripts/Fetch_ENSO/FetchENSO.py

process-data:
    uv run scripts/Process_Data/ProcessData.py

# ! Just Run Plot Outputs
plot-all:
    uv run scripts/Plot_Graph/PlotGraph.py --full --no-temps --seasons-only --video

plot-graphs-full:
    uv run scripts/Plot_Graph/PlotGraph.py --full

plot-graphs-no-temps:
    uv run scripts/Plot_Graph/PlotGraph.py --no-temps

plot-graphs-seasons-only:
    uv run scripts/Plot_Graph/PlotGraph.py --seasons-only

plot-videos-only:
    uv run scripts/Plot_Graph/PlotGraph.py --video