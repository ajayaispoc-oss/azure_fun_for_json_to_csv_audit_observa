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

