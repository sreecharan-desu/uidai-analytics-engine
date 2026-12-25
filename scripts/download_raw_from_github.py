import sys
import os

# Add scripts directory to path to import utils
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from github_utils import download_from_release


def download_raw_data():
    # Enrollment is published as enrollment.csv; enrolment.csv is a legacy spelling
    required = ["biometric.csv", "demographic.csv"]
    enrollment_names = ["enrollment.csv", "enrolment.csv"]
    output_dir = "public/datasets"

    print("Starting download of raw datasets from GitHub...")
    ok = {f: download_from_release(f, output_dir, tag_name="dataset-raw") for f in required}
    enrollment_ok = False
    for f in enrollment_names:
        if download_from_release(f, output_dir, tag_name="dataset-raw"):
            enrollment_ok = True
            break

    missing = [f for f, done in ok.items() if not done]
    if not enrollment_ok:
        missing.append("enrollment.csv")
    if missing:
        print(f"Error: could not download: {', '.join(missing)}")
        return False
    return True


if __name__ == "__main__":
    sys.exit(0 if download_raw_data() else 1)
