import os
import json
import logging
import time
import azure.functions as func
import pandas as pd
from io import StringIO
from azure.storage.blob.aio import BlobServiceClient

app = func.FunctionApp(http_auth_level=func.AuthLevel.ANONYMOUS)

# Environment configuration
CONNECTION_STR = os.environ.get("InvoiceStorageConnection")
INPUT_CONTAINER = "input-invoices"
OUTPUT_CONTAINER = "output-data"
AUDIT_CONTAINER = "audit-logs"  # Dedicated container for audit trails

@app.route(route="ProcessBatchInvoices", methods=["POST"])
async def process_batch_invoices(req: func.HttpRequest) -> func.HttpResponse:
    # 1. Observability: Start performance stopwatch and capture request metadata
    start_time = time.time()
    correlation_id = req.headers.get("x-ms-request-id", os.urandom(6).hex())
    
    # Structured logging contextual dictionary (custom dimensions for Application Insights)
    log_extra = {
        "customDimensions": {
            "CorrelationId": correlation_id,
            "Route": "ProcessBatchInvoices",
            "InputContainer": INPUT_CONTAINER,
            "OutputContainer": OUTPUT_CONTAINER
        }
    }
    
    logging.info(f"⚡ Execution started for Correlation ID: {correlation_id}", extra=log_extra)
    
    if not CONNECTION_STR:
        logging.error("❌ Configuration Error: 'InvoiceStorageConnection' is missing.", extra=log_extra)
        return func.HttpResponse(json.dumps({"error": "Configuration Error"}), mimetype="application/json", status_code=500)
        
    invoice_data_list = []
    processed_blobs = []
    execution_status = "Failed"
    output_csv_filename = "N/A"
    
    try:
        async with BlobServiceClient.from_connection_string(CONNECTION_STR) as blob_service_client:
            container_client = blob_service_client.get_container_client(INPUT_CONTAINER)
            output_container_client = blob_service_client.get_container_client(OUTPUT_CONTAINER)
            audit_container_client = blob_service_client.get_container_client(AUDIT_CONTAINER)
            
            # 2. Auditing & Processing: Scan and Read Input Blobs
            async for blob in container_client.list_blobs():
                if blob.name.endswith('.json'):
                    logging.info(f"🔍 Discovered file: {blob.name}", extra=log_extra)
                    blob_client = container_client.get_blob_client(blob.name)
                    
                    blob_data = await blob_client.download_blob()
                    stream = await blob_data.readall()
                    json_content = json.loads(stream)
                    
                    invoice_data_list.append(json_content)
                    processed_blobs.append(blob.name)
            
            log_extra["customDimensions"]["TotalFilesFound"] = len(processed_blobs)
            
            # 3. Data Compilation & Export Execution
            if invoice_data_list:
                df = pd.DataFrame(invoice_data_list)
                
                csv_buffer = StringIO()
                df.to_csv(csv_buffer, index=False)
                csv_content_string = csv_buffer.getvalue()
                
                timestamp = pd.Timestamp.now().strftime("%Y%m%d_%H%M%S")
                output_csv_filename = f"compiled_invoices_{timestamp}.csv"
                log_extra["customDimensions"]["OutputFileGenerated"] = output_csv_filename
                
                # Upload the CSV compilation
                dest_blob_client = output_container_client.get_blob_client(output_csv_filename)
                await dest_blob_client.upload_blob(csv_content_string.encode('utf-8'), overwrite=True)
                csv_buffer.close()
                
                logging.info(f"📤 Successfully compiled data to {output_csv_filename}", extra=log_extra)
                execution_status = "Success"
            else:
                logging.warning("⚠️ Execution completed with no source files processed.", extra=log_extra)
                execution_status = "No Files Processed"
                
            return func.HttpResponse(
                json.dumps({
                    "status": "Success", 
                    "processed_files_count": len(invoice_data_list), 
                    "output_file": output_csv_filename,
                    "correlation_id": correlation_id
                }),
                mimetype="application/json",
                status_code=200
            )
            
    except Exception as e:
        execution_status = "Exception Caught Failed"
        log_extra["customDimensions"]["ExceptionMessage"] = str(e)
        # Critical tracking: logs full stack traces directly to App Insights
        logging.exception(f"💥 Exception in batch routing worker engine: {str(e)}", extra=log_extra)
        
        return func.HttpResponse(
            json.dumps({"status": "Failure", "error": str(e), "correlation_id": correlation_id}),
            mimetype="application/json",
            status_code=500
        )
        
    finally:
        # 4. Final Auditing Ledger: Calculate total duration & construct an immutable log entry
        duration = time.time() - start_time
        log_extra["customDimensions"]["DurationSeconds"] = round(duration, 4)
        log_extra["customDimensions"]["ExecutionStatus"] = execution_status
        
        # Structure payload for your long-term audit trail
        audit_record = {
            "correlation_id": correlation_id,
            "timestamp": pd.Timestamp.now().isoformat(),
            "execution_status": execution_status,
            "duration_seconds": round(duration, 4),
            "input_files_processed": processed_blobs,
            "output_file_created": output_csv_filename,
            "triggered_by": req.headers.get("User-Agent", "Unknown Orchestrator")
        }
        
        # Write to Azure Application Insights Analytics metric log
        logging.info(f"🏁 Execution finished. Status: {execution_status} | Duration: {round(duration, 4)}s", extra=log_extra)
        
        # Save explicit json audit file record inside storage for data regulatory compliance
        try:
            async with BlobServiceClient.from_connection_string(CONNECTION_STR) as audit_service_client:
                audit_container_client = audit_service_client.get_container_client(AUDIT_CONTAINER)
                audit_blob_name = f"audit_ledger_{correlation_id}.json"
                audit_blob_client = audit_container_client.get_blob_client(audit_blob_name)
                await audit_blob_client.upload_blob(json.dumps(audit_record, indent=4), overwrite=True)
        except Exception as audit_err:
            logging.error(f"❌ Failed to persist independent audit record: {str(audit_err)}")
