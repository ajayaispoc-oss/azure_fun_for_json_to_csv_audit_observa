#define blob locations :
CONNECTION_STR = os.environ.get("InvoiceStorageConnection")
INPUT_CONTAINER = "input-invoices"
OUTPUT_CONTAINER = "output-data"
AUDIT_CONTAINER = "audit-logs"
PROCESSED_CONTAINER = "invoice-processed"
ERROR_CONTAINER = "not-processed"

#Enable application insights
get the INSTRUMENTATION KEY under configuration-->properties
output :
+ curl -X POST http://localhost:7071/api/ProcessBatchInvoices
{"status": "Success", "processed_files_count": 2, "output_file": "compiled_invoices_20260613_195621.csv", "correlation_id": "48437edb363b"}(.venv) ajay [ ~/azure_fun_for_json_to_csv_audit_observa ]$

import os
import json
import logging
import time
import urllib.parse
import azure.functions as func
import pandas as pd
from io import StringIO
from azure.storage.blob.aio import BlobServiceClient
from sqlalchemy import create_engine

app = func.FunctionApp(http_auth_level=func.AuthLevel.ANONYMOUS)

# Environment configuration
CONNECTION_STR = os.environ.get("InvoiceStorageConnection")
INPUT_CONTAINER = "input-invoices"
OUTPUT_CONTAINER = "output-data"
AUDIT_CONTAINER = "audit-logs"  
PROCESSED_CONTAINER = "invoice-processed"
ERROR_CONTAINER = "not-processed"

def extract_values_and_clean_keys(raw_dict):
    """
    Helper function to navigate the nested JSON 'value' dictionaries
    and convert spaces to underscores for PostgreSQL compatibility.
    """
    cleaned_data = {}
    if not isinstance(raw_dict, dict):
        return cleaned_data
        
    for k, v in raw_dict.items():
        # Postgres best practice: lowercase column names with underscores instead of spaces
        clean_key = str(k).strip().replace(' ', '_').replace('__', '_').lower()
        
        # Extract the actual value from the nested {"value": ..., "confidence": ...} structure
        if isinstance(v, dict) and 'value' in v:
            cleaned_data[clean_key] = v.get('value')
        else:
            cleaned_data[clean_key] = v
            
    return cleaned_data

@app.route(route="ProcessBatchInvoices", methods=["POST"])
async def process_batch_invoices(req: func.HttpRequest) -> func.HttpResponse:
    start_time = time.time()
    correlation_id = req.headers.get("x-ms-request-id", os.urandom(6).hex())
    
    log_extra = {
        "customDimensions": {
            "CorrelationId": correlation_id,
            "Route": "ProcessBatchInvoices"
        }
    }
    
    logging.info(f"⚡ Execution started for Correlation ID: {correlation_id}", extra=log_extra)
    
    if not CONNECTION_STR:
        logging.error("❌ Configuration Error: 'InvoiceStorageConnection' is missing.")
        return func.HttpResponse(json.dumps({"error": "Configuration Error"}), status_code=500)
        
    invoice_data_list = []
    processed_blobs = []
    execution_status = "Failed"
    output_csv_filename = "N/A"
    timestamp_folder = pd.Timestamp.now().strftime("%Y-%m-%d-%H-%M")
    
    try:
        async with BlobServiceClient.from_connection_string(CONNECTION_STR) as blob_service_client:
            container_client = blob_service_client.get_container_client(INPUT_CONTAINER)
            output_container_client = blob_service_client.get_container_client(OUTPUT_CONTAINER)
            
            # 1. Processing: Scan and Read Input Blobs
            async for blob in container_client.list_blobs():
                if blob.name.endswith('.json'):
                    logging.info(f"🔍 Discovered file: {blob.name}", extra=log_extra)
                    blob_client = container_client.get_blob_client(blob.name)
                    source_url = blob_client.url
                    
                    try:
                        blob_data = await blob_client.download_blob()
                        stream = await blob_data.readall()
                        json_content = json.loads(stream)
                        
                        # --- NEW JSON EXTRACTION LOGIC ---
                        # Extract Header Data
                        header_raw = json_content.get("header_schema", {})
                        header_data = extract_values_and_clean_keys(header_raw)
                        
                        # Extract Line Items (Note: handling the space in 'line_item schema' from your JSON)
                        lines_raw = json_content.get("line_item schema", [])
                        
                        if lines_raw:
                            for line in lines_raw:
                                combined_row = extract_values_and_clean_keys(line)
                                combined_row.update(header_data) # Inject header info into each line item
                                invoice_data_list.append(combined_row)
                        else:
                            # If there are no line items, just append the header data
                            invoice_data_list.append(header_data)
                        # ---------------------------------
                        
                        processed_blobs.append(blob.name)
                        
                        # Success Route: Move Blob
                        dest_blob_client = blob_service_client.get_blob_client(container=PROCESSED_CONTAINER, blob=blob.name)
                        await dest_blob_client.start_copy_from_url(source_url)
                        await blob_client.delete_blob()
                        
                    except Exception as file_error:
                        logging.warning(f"⚠️ Validation failed for {blob.name}: {str(file_error)}", extra=log_extra)
                        
                        # Error Route: Move Blob
                        error_blob_name = f"{timestamp_folder}/{blob.name}"
                        error_blob_client = blob_service_client.get_blob_client(container=ERROR_CONTAINER, blob=error_blob_name)
                        await error_blob_client.start_copy_from_url(source_url)
                        await blob_client.delete_blob()
            
            # 2. Data Compilation & Export Execution
            if invoice_data_list:
                # Pandas will automatically map all extracted columns dynamically
                df = pd.DataFrame(invoice_data_list)
                
                # Create CSV Backup Buffer
                csv_buffer = StringIO()
                df.to_csv(csv_buffer, index=False)
                csv_content_string = csv_buffer.getvalue()
                
                timestamp = pd.Timestamp.now().strftime("%Y%m%d_%H%M%S")
                output_csv_filename = f"compiled_invoices_{timestamp}.csv"
                
                dest_output_client = output_container_client.get_blob_client(output_csv_filename)
                await dest_output_client.upload_blob(csv_content_string.encode('utf-8'), overwrite=True)
                csv_buffer.close()
                logging.info(f"📤 Uploaded CSV backup: {output_csv_filename}", extra=log_extra)
                
                # --- POSTGRESQL DATABASE PERSISTENCE LAYER ---
                DB_USER = os.environ.get("PG_USER")
                DB_PASS = os.environ.get("PG_PASS")
                DB_HOST = "psqlsrvragenticapdev.postgres.database.azure.com"
                DB_NAME = os.environ.get("PG_DBNAME", "postgres")
                
                if DB_USER and DB_PASS:
                    try:
                        logging.info(f"Connecting to PostgreSQL host: {DB_HOST}", extra=log_extra)
                        encoded_pass = urllib.parse.quote_plus(DB_PASS)
                        db_connection_str = f"postgresql://{DB_USER}:{encoded_pass}@{DB_HOST}:5432/{DB_NAME}"
                        
                        engine = create_engine(db_connection_str)
                        
                        # Writes the DataFrame dynamically to PostgreSQL. 
                        # Pandas will automatically create or align with the target table columns.
                        df.to_sql('extracted_invoices', con=engine, if_exists='append', index=False)
                        
                        logging.info("✅ Successfully inserted batch data into PostgreSQL.", extra=log_extra)
                        engine.dispose()
                        
                    except Exception as db_err:
                        logging.error(f"❌ PostgreSQL insertion failed: {str(db_err)}", extra=log_extra)
                        raise db_err # Fails the batch gracefully so we log the error
                else:
                    logging.warning("⚠️ PostgreSQL credentials not configured. Skipping DB insert.", extra=log_extra)
                # ---------------------------------------------
                
                execution_status = "Success"
            else:
                execution_status = "No Valid Files Processed"
                
            return func.HttpResponse(
                json.dumps({"status": execution_status, "processed": len(processed_blobs)}),
                mimetype="application/json",
                status_code=200
            )
            
    except Exception as e:
        execution_status = "Failed"
        logging.exception(f"💥 Exception in batch routing: {str(e)}", extra=log_extra)
        return func.HttpResponse(json.dumps({"error": str(e)}), status_code=500)
        
    finally:
        # Audit Log Generation
        duration = time.time() - start_time
        audit_record = {
            "correlation_id": correlation_id,
            "timestamp": pd.Timestamp.now().isoformat(),
            "status": execution_status,
            "duration_seconds": round(duration, 4),
            "files_processed": processed_blobs
        }
        
        try:
            async with BlobServiceClient.from_connection_string(CONNECTION_STR) as audit_service_client:
                audit_container_client = audit_service_client.get_container_client(AUDIT_CONTAINER)
                await audit_container_client.get_blob_client(f"audit_ledger_{correlation_id}.json").upload_blob(json.dumps(audit_record), overwrite=True)
        except Exception as audit_err:
            pass # Failsafe
