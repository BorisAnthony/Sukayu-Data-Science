from Fetch_ENSO import FetchENSO
from Process_Data import ProcessData

def main():
    try:
        FetchENSO.fetch_enso()
    except RuntimeError as e:
        print(f"{e}\nENSO - Continuing with the saved ENSO data")
    
    ProcessData.process_data()

if __name__ == "__main__":
    main()
