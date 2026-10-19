from Expand_Database import ExpandDatabase
from Scrape_ENSO import ScrapeENSO
from Process_Data import ProcessData
# from Generate_Heatmaps import GenerateHeatmaps

def main():
    # Call the main functions of the other scripts
    ExpandDatabase.expand_database()
    try:
        ScrapeENSO.scrape_enso()
    except RuntimeError as e:
        print(f"{e}\nENSO - Continuing with the saved ENSO data")
    ProcessData.process_data()
    # GenerateHeatmaps.generate_heatmaps()
    # GenerateHeatmaps.generate_html()

if __name__ == "__main__":
    main()
