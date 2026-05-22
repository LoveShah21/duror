import requests
from urllib.parse import urlparse
from typing import Dict, Any, Optional
from duror_worker.tools.registry import tool_registry, ToolClassification
from duror_worker.telemetry import trace_tool_call

def _extract_peer_name(url: str) -> str:
    try:
        parsed = urlparse(url)
        return parsed.netloc or "unknown"
    except Exception:
        return "unknown"

@tool_registry.register("http_get", default_classification=ToolClassification.NONDETERMINISTIC_READ)
def http_get(
    url: str,
    headers: Optional[Dict[str, str]] = None,
    params: Optional[Dict[str, Any]] = None,
    timeout: float = 10.0
) -> Dict[str, Any]:
    """
    Perform an HTTP GET request. Default classification is NONDETERMINISTIC_READ.
    """
    peer_name = _extract_peer_name(url)
    with trace_tool_call(
        tool_name="http_get",
        net_peer_name=peer_name,
        http_method="GET",
        http_url=url
    ) as span:
        try:
            span.add_event("http.request", {"url": url})
            response = requests.get(url, headers=headers, params=params, timeout=timeout)
            
            # Record response metadata
            span.set_attribute("http.response.status_code", response.status_code)
            span.set_attribute("http.response.body.size", len(response.content))
            span.add_event("http.response", {
                "status_code": response.status_code,
                "headers": str(dict(response.headers))
            })
            
            # Parse json body if possible
            try:
                body = response.json()
            except Exception:
                body = response.text

            return {
                "status_code": response.status_code,
                "headers": dict(response.headers),
                "body": body
            }
        except Exception as e:
            span.record_exception(e)
            return {
                "error": str(e),
                "status_code": 0,
                "body": None
            }

@tool_registry.register("http_post", default_classification=ToolClassification.SIDE_EFFECTING)
def http_post(
    url: str,
    headers: Optional[Dict[str, str]] = None,
    json: Optional[Dict[str, Any]] = None,
    data: Optional[Any] = None,
    timeout: float = 15.0
) -> Dict[str, Any]:
    """
    Perform an HTTP POST request. Default classification is SIDE_EFFECTING.
    """
    peer_name = _extract_peer_name(url)
    with trace_tool_call(
        tool_name="http_post",
        net_peer_name=peer_name,
        http_method="POST",
        http_url=url
    ) as span:
        try:
            span.add_event("http.request", {"url": url})
            response = requests.post(url, headers=headers, json=json, data=data, timeout=timeout)
            
            span.set_attribute("http.response.status_code", response.status_code)
            span.set_attribute("http.response.body.size", len(response.content))
            span.add_event("http.response", {
                "status_code": response.status_code,
                "headers": str(dict(response.headers))
            })
            
            try:
                body = response.json()
            except Exception:
                body = response.text

            return {
                "status_code": response.status_code,
                "headers": dict(response.headers),
                "body": body
            }
        except Exception as e:
            span.record_exception(e)
            return {
                "error": str(e),
                "status_code": 0,
                "body": None
            }
