run-pipeline:
    uv run scripts/RunPipeline.py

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