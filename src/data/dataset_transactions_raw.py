import os
from kaggle.api.kaggle_api_extended import KaggleApi

#Rutas base
BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
OUTPUT_DIR = os.path.join(BASE_DIR, "data", "raw","external")

def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    print("Autenticando con KaggleAPI")
    api =KaggleApi()
    api.authenticate()

    print("Descargando dataset de fraude de Kaggle")
    api.dataset_download_files(
        dataset="mlg-ulb/creditcardfraud",
        path=OUTPUT_DIR,
        unzip=True
    )
    print(f"Descarga completada. Ficheros en: {OUTPUT_DIR}")
    print(f"Contenido del directorio:\n {os.listdir(OUTPUT_DIR)}")

if __name__ == "__main__":
    main()