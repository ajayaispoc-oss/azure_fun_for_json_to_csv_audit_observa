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


# ... (Existing CSV Buffer & Upload Logic) ...
            await dest_output_client.upload_blob(csv_content_string.encode('utf-8'), overwrite=True)
            csv_buffer.close()
            logging.info(f"📤 Successfully compiled data to {output_csv_filename}", extra=log_extra)
            
            # ---------------------------------------------------------
            # NEW: POSTGRESQL DATABASE PERSISTENCE LAYER
            # ---------------------------------------------------------
            DB_USER = os.environ.get("PG_USER")
            DB_PASS = os.environ.get("PG_PASS")
            DB_HOST = "psqlsrvragenticapdev.postgres.database.azure.com"
            DB_NAME = os.environ.get("PG_DBNAME", "postgres") # Default to 'postgres' if not set
            
            if DB_USER and DB_PASS:
                try:
                    logging.info(f"Connecting to PostgreSQL host: {DB_HOST}", extra=log_extra)
                    
                    # Encode password safely to handle special characters
                    encoded_pass = urllib.parse.quote_plus(DB_PASS)
                    db_connection_str = f"postgresql://{DB_USER}:{encoded_pass}@{DB_HOST}:5432/{DB_NAME}"
                    
                    # Initialize SQLAlchemy Engine
                    engine = create_engine(db_connection_str)
                    
                    # Write the DataFrame directly to the 'processed_invoices' table.
                    # if_exists='append' ensures we add to the table without dropping it.
                    df.to_sql('processed_invoices', con=engine, if_exists='append', index=False)
                    
                    logging.info("✅ Successfully inserted batch data into PostgreSQL.", extra=log_extra)
                    engine.dispose()
                    
                except Exception as db_err:
                    logging.error(f"❌ PostgreSQL insertion failed: {str(db_err)}", extra=log_extra)
                    raise db_err # Escalate to the main try-except block to trigger the Error Route
            else:
                logging.warning("⚠️ PostgreSQL credentials not configured. Skipping DB insert.", extra=log_extra)
            # ---------------------------------------------------------

            execution_status = "Success"
            
            return func.HttpResponse(...)

