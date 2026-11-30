TGT (AND METRICS) SHEET: "FILE NOT FOUND" FROM GOOGLE DRIVE

WHY IT FAILED
  Google Drive answers "File not found" (404) for a file that is in a Shared Drive when the request does not say it is
  a Shared Drive request. The sharing was correct, but the request could not see the file.
  The reader now sends supportsAllDrives=true with every request.

WHAT CHANGED
  build_metrics.py   the Drive requests (metadata, export, download) ask for Shared Drive files too.
                     A 404 now names the service account email to share with, and says what to do for a Shared Drive.

CHECK THE SHARING (2 minutes)
  1. Open the TGT vs ACHD file in Google Drive. Look at the top of the page:
     - If it shows "My Drive" > the file: open Share and check that the service account email is listed.
     - If it shows a Shared Drive name: open that Shared Drive > Manage members, and add the service account email there.
  2. The email to add is the "client_email" of the service account key, ending in .iam.gserviceaccount.com.
     The error message now prints it, so compare it with the email you shared with (the spelling must match).
  3. The file ID in the URL is the value in the workflow: 1wLXQhFqJNU0p_wVK4MN2LH3EnNS3976D.

THEN
  Actions > "TGT vs ACHD from the Google Sheet" > Run workflow.

TESTS (from the repo root)
  METRICS_XLSX=Metrics_Data.xlsx python tests/test_build_metrics_drive.py   (12)
  METRICS_XLSX=Metrics_Data.xlsx python tests/test_build_metrics_main.py    (4)
