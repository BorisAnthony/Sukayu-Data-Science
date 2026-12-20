from Fetch_ENSO import FetchENSO
from Process_Data import ProcessData
# from Generate_Heatmaps import GenerateHeatmaps

def main():
    # Call the main functions of the other scripts
    try:
        FetchENSO.fetch_enso()
    except RuntimeError as e:
        print(f"{e}\nENSO - Continuing with the saved ENSO data")
    ProcessData.process_data()
    # GenerateHeatmaps.generate_heatmaps()
    # GenerateHeatmaps.generate_html()

if __name__ == "__main__":
    main()
