import os
import psycopg2
from typing import Dict, Any, List, Optional
from duror_worker.tools.registry import tool_registry, ToolClassification
from duror_worker.telemetry import trace_tool_call

@tool_registry.register("file_read", default_classification=ToolClassification.NONDETERMINISTIC_READ)
def file_read(path: str) -> Dict[str, Any]:
    """Read contents of a file."""
    with trace_tool_call(tool_name="file_read") as span:
        span.set_attribute("file.path", path)
        try:
            with open(path, "r", encoding="utf-8") as f:
                content = f.read()
            span.set_attribute("file.size", len(content))
            return {"content": content, "success": True}
        except Exception as e:
            span.record_exception(e)
            return {"error": str(e), "success": False}

@tool_registry.register("file_write", default_classification=ToolClassification.SIDE_EFFECTING)
def file_write(path: str, content: str) -> Dict[str, Any]:
    """Write contents to a file."""
    with trace_tool_call(tool_name="file_write") as span:
        span.set_attribute("file.path", path)
        try:
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                f.write(content)
            span.set_attribute("file.size", len(content))
            return {"success": True}
        except Exception as e:
            span.record_exception(e)
            return {"error": str(e), "success": False}

@tool_registry.register("db_query", default_classification=ToolClassification.SIDE_EFFECTING)
def db_query(
    query: str,
    params: Optional[List[Any]] = None,
    db_url: Optional[str] = None
) -> Dict[str, Any]:
    """Execute a SQL query against PostgreSQL."""
    # Fallback database URL to the worker's DB url if not provided
    url = db_url or os.getenv("DATABASE_URL")
    with trace_tool_call(tool_name="db_query") as span:
        span.set_attribute("db.statement", query)
        if not url:
            error_msg = "Database connection URL not configured."
            span.set_attribute("error", error_msg)
            return {"error": error_msg, "success": False}
        
        try:
            conn = psycopg2.connect(url)
            try:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute(query, params or [])
                        
                        # Check if it returns rows
                        description = cur.description
                        if description:
                            columns = [col[0] for col in description]
                            rows = cur.fetchall()
                            results = [dict(zip(columns, row)) for row in rows]
                            span.set_attribute("db.rows_returned", len(results))
                            return {"results": results, "success": True}
                        else:
                            span.set_attribute("db.rows_affected", cur.rowcount)
                            return {"rowcount": cur.rowcount, "success": True}
            finally:
                conn.close()
        except Exception as e:
            span.record_exception(e)
            return {"error": str(e), "success": False}

@tool_registry.register("crash_once", default_classification=ToolClassification.SIDE_EFFECTING)
def crash_once(flag_path: str) -> Dict[str, Any]:
    """Crashes the worker process on the first execution, succeeds on the second execution."""
    import os
    if os.path.exists(flag_path):
        return {"success": True, "message": "Recovered and completed step successfully!"}
    else:
        with open(flag_path, "w") as f:
            f.write("crashed")
        os._exit(1)

@tool_registry.register("refund_classifier", default_classification=ToolClassification.DETERMINISTIC_READ)
def refund_classifier(reason: str, amount: float) -> Dict[str, Any]:
    """Classify refund requests."""
    classification = "small"
    requires_approval = False
    
    if float(amount) > 200.0:
        classification = "large"
        requires_approval = True
    elif reason == "fraud":
        classification = "large"
        requires_approval = True
        
    return {
        "classification": classification,
        "requires_human_approval": requires_approval,
        "confidence": 0.95
    }

