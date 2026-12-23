import io
import zipfile

from fastapi import FastAPI, UploadFile, File
from starlette.responses import JSONResponse

from analytics.ClientAnalyticsProcessor import ClientAnalyticsProcessor
from controller.DataIngestionImpl import DataIngestionImpl
from controller.FeedbackV2DataIngestionImpl import FeedbackV2DataIngestionImpl
from controller.PreviewDataIngestionImpl import PreviewDataIngestionImpl
from controller.PreviewHeaderDataIngestionImpl import PreviewHeaderDataIngestionImpl
from controller.PropertyManager import PropertyManager
from controller.ServiceReportsV2DataIngestionImpl import ServiceReportsV2DataIngestionImpl
from model.FeedbackV2PayloadRequest import FeedbackV2PayloadRequest
from model.ServiceReportV2PayloadRequest import ServiceReportV2PayloadRequest
from service.ClientService import ClientService

app = FastAPI()
property_manager = PropertyManager()
data_ingestion = DataIngestionImpl(property_manager)
feedbackv2_data_ingestion = FeedbackV2DataIngestionImpl(property_manager)
preview_header_data_ingestion = PreviewHeaderDataIngestionImpl(property_manager)
preview_data_ingestion = PreviewDataIngestionImpl(property_manager)
client_service = ClientService(property_manager)
client_analytics_processor = ClientAnalyticsProcessor(property_manager)
servicereportv2_data_ingestion = ServiceReportsV2DataIngestionImpl(property_manager)

@app.get("/")
def read_root():
    return {"Hello": "World"}

@app.get("/ping")
def get_ping():
    return "pong"


@app.get("/configs")
def get_service_configs():
    return property_manager.get_list_of_configs()

@app.post("/notification/emit")
def emit_notification():
    print("[INFO] Emit notification for testing purposes only")
    client_service.send_notification("update", "test", "OK", "Test notification")

@app.post("/clients")
def load_client_data(records: list[str]):
    print("Number of records to load : " + str(len(records)))
    result = data_ingestion.load_feed_data_from_json_feed(records, "SYSTEM")
    if result:
        client_service.send_notification("update", "load", "OK", "Stored region data into datastore successfully")
    else:
        client_service.send_notification("update", "load", "ERROR", "An error occurred when loading region data")

@app.post("/feedbackv2")
def load_feedbackv2_data(feedbackV2Request: FeedbackV2PayloadRequest):
    records = feedbackV2Request.records
    userId = feedbackV2Request.user_id
    print(f"Number of feedback records to load for {userId} : {len(records)}")
    result = feedbackv2_data_ingestion.load_feed_data_from_json_feed(records, userId)
    if result:
        client_service.send_notification("update", "load", "OK", "Stored feedback into datastore successfully")
    else:
        client_service.send_notification("update", "load", "ERROR", "An error occurred when loading feedback data")

@app.post("/servicereportv2")
def load_servicereportv2_data(serviceReportV2Request : ServiceReportV2PayloadRequest):
    records = serviceReportV2Request.records
    userId = serviceReportV2Request.user_id
    print(f"Number of service report records to load for {userId} : {len(records)}")
    result = servicereportv2_data_ingestion.load_feed_data_from_json_feed(records, userId)
    if result:
        client_service.send_notification("update", "load", "OK", "Stored service report into datastore successfully")
    else:
        client_service.send_notification("update", "load", "ERROR", "An error occurred when loading feedback data")


@app.post("/preview/headers")
def load_preview_headers(records: list[str]):
    print("Number of preview headers to load : " + str(len(records)))
    result = preview_header_data_ingestion.load_feed_data_from_json_feed(records, "SYSTEM")
    if result:
        print("Loaded preview headers successfully")
    else:
        print("Failed to load preview headers successfully")

@app.post("/preview/data")
def load_preview_data(records : list[str]):
    print("Number of preview data to load : " + str(len(records)))
    result = preview_data_ingestion.load_feed_data_from_json_feed(records, "SYSTEM")
    if result:
        print("Loaded preview data successfully")
    else:
        print("Failed to load preview data successfully")

@app.post("/analytics/load/all")
def load_analytics_for_all_users():
    print("Load Analytics for all assets...")
    client_analytics_processor.run_analytics()
    client_service.send_notification("update", "load", "OK", "Loading analytics completed")

@app.post("/analytics/load/by-user")
def load_analytics_by_user_id(user_id_list : list[str]):
    print(f"Load Analytics for {len(user_id_list)} assets...")
    client_analytics_processor.run_analytics_by_user_ids(user_id_list)
    client_service.send_notification("update", "load", "OK", "Loading analytics completed")


@app.get("/config")
def get_config():
    return property_manager.get_list_of_configs()


#
#   To upload the feed file, requestor must ensure that
#   the following fields are set in the multi-part form

#   key = "file"    value = <uploaded_file>
#
@app.post("/upload")
async def upload_file(file: UploadFile = File(...)):
    if not file.filename.endswith(".zip"):
        return JSONResponse(status_code=400, content={"error": "Only ZIP files are supported."})
        # Read the uploaded file into memory
    zip_bytes = await file.read()
    zip_stream = io.BytesIO(zip_bytes)

    results = {}

    # create a dictionary, where the key is the subfolder (i.e. the date such as '2025-08-08')
    # and the values are the list of files that are in the subfolder

    files_dict = {}

    with zipfile.ZipFile(zip_stream, "r") as zip_ref:
        all_files = zip_ref.namelist()
        text_files = [f for f in all_files if f.endswith(".txt") and "/" in f]
        text_files.sort(key=lambda x: x.split("/")[0])  # Sort by subdirectory

        for file_name in text_files:
            date = file_name.split("/")[0]
            if files_dict.get(date) is None:
                files_dict.update({date: [file_name]})
            else:
                list = files_dict.get(date)
                list.append(file_name)
                files_dict.update({date: list})

        # sort the keys in the map (by date)
        sorted(files_dict.keys())

        for k, v in files_dict.items():
            # get the list of files for the selected (dated) subdirectory
            # and pass this into the loader
            for file_name in v:
                with zip_ref.open(file_name) as f:
                    with io.TextIOWrapper(f, encoding="utf-8") as buffer_content:
                        data_ingestion.load_feed_data_via_text_wrapper(file_name, buffer_content)

    return {"files": results}
