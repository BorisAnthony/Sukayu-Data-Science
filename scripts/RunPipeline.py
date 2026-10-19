from Expand_Database import ExpandDatabase
from Scrape_ENSO import ScrapeENSO
from Process_Data import ProcessData
# from Generate_Heatmaps import GenerateHeatmaps

def main():
    # Call the main functions of the other scripts
    ExpandDatabase.expand_database()
    ScrapeENSO.scrape_enso()
    ProcessData.process_data()
    # GenerateHeatmaps.generate_heatmaps()
    # GenerateHeatmaps.generate_html()

if __name__ == "__main__":
    main()
