import sys
import os

# Add scripts directory to path to import utils
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from github_utils import upload_to_release


def upload_processed_data():
    files_to_upload = [
        "public/master_dataset_final.csv",
        "public/datasets/biometric_full.csv",
        "public/datasets/enrollment_full.csv",
        "public/datasets/demographic_full.csv",
    ]

    print("Starting upload of processed datasets to GitHub...")
    missing = []
    failed = []
    for file_path in files_to_upload:
        if not os.path.exists(file_path):
            print(f"Error: File not found {file_path}")
            missing.append(file_path)
            continue
        if not upload_to_release(file_path, tag_name="dataset-latest"):
            failed.append(file_path)

    if missing or failed:
        if missing:
            print(f"Missing files: {', '.join(missing)}")
        if failed:
            print(f"Failed uploads: {', '.join(failed)}")
        return False
    return True


if __name__ == "__main__":
    sys.exit(0 if upload_processed_data() else 1)
