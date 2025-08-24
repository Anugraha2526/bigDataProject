import os,sys,requests
import time
from zipfile import ZipFile
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utility.utility import setup_logging,format_time

def download_zip_file(url, output_dir):
    response= requests.get(url, stream=True)
    os.makedirs(output_dir, exist_ok=True)
    if response.status_code == 200:
        filename = os.path.join(output_dir, "download.zip")
        with open(filename, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    f.write(chunk)
        logger.info(f"Download zip file : {filename}")
        return filename
    else:
        raise Exception(f"Failed to download file Status code : {response.status_code}")
    

def extract_zip_file(zip_filename, output_dir):

    with ZipFile(zip_filename,"r") as zip_file:
        zip_file.extractall(output_dir)

    logger.info(f"Extracted files written to: {output_dir}")
    logger.info("Removing the zip file")
    os.remove(zip_filename)

if __name__ == "__main__":

    logger = setup_logging("extract.log")
    start = time.time()
    logger.info("Extract stage started")

    if len(sys.argv) < 2:
        logger.error("Extraction path is required")
        logger.error("Exame Usage:")
        logger.error("python3 execute.py /home/anugraha/Documents/Data/Extraction")
    else:
        try:
            print("Starting Extraction Engine...")
            EXTRACT_PATH = sys.argv[1]
            KAGGLE_URL = "https://storage.googleapis.com/kaggle-data-sets/7879501/12486879/bundle/archive.zip?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=gcp-kaggle-com%40kaggle-161607.iam.gserviceaccount.com%2F20250823%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20250823T133035Z&X-Goog-Expires=259200&X-Goog-SignedHeaders=host&X-Goog-Signature=ae6d8b09580c1eff93f117515f4509b20633bb4371f8851b5070e0221ea0fdd010f97666489b3a9d5a4a67715b277de3ede2069def8f4975d5533113e368c14f9998cf12f32f761940dc408d1fc458a9c72bddb70cc04ec7adbfa1e2159b25b76a5d2caea3347ade7c21c6d114d3ad0dfc90764f37886410944a64cf1b511604b322353cbeebca0d4fc118078cd9b28087a15400e8177447f5c86418d2f30815f44ecb85e33095defac1ad80154fa2f33437b54fe7bddbbd32314fae96adf4d76aef723b740bfbd9fcb1065fbfad0cfcd44f63f1428e7aa75ce8d4a91526edc1788b89b4f33a002b66cdc4a0faeefcc43b58a671bc8e8ac069ef6e42f5bd8fea" 
            zip_filename = download_zip_file(KAGGLE_URL, EXTRACT_PATH)
            extract_zip_file(zip_filename, EXTRACT_PATH)
            
            logger.info ("Extraction Sucessfully Completed!!!")
        except Exception as e:
            logger.error(f"Error: {e}")

    end = time.time()
    logger.info("Load stage completed")
    logger.info(f"Total time taken {format_time(end-start)}")
        