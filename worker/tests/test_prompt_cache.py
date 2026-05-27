import pytest
import psycopg2
import uuid
import time
import os
from duror_worker.executor import clean_payload, compute_cache_key

DB_URL = os.getenv("DATABASE_URL", "postgresql://duror:duror_password@localhost:5432/duror")
TENANT_ID = "00000000-0000-0000-0000-000000000001"

def test_clean_payload():
    payload = {
        "model": "gpt-4o-mini",
        "prompt": "Hello {{ inputs.name }}",
        "_otel_context": {"traceparent": "abc"},
        "inputs": {
            "name": "Alice",
            "_otel_context": {"traceparent": "def"}
        }
    }
    cleaned = clean_payload(payload)
    assert "_otel_context" not in cleaned
    assert "_otel_context" not in cleaned["inputs"]
    assert cleaned["model"] == "gpt-4o-mini"
    assert cleaned["inputs"]["name"] == "Alice"

def test_compute_cache_key():
    key1 = compute_cache_key("1.0.0", "classify", {"prompt": "hello", "_otel_context": {"t": 1}})
    key2 = compute_cache_key("1.0.0", "classify", {"prompt": "hello", "_otel_context": {"t": 2}})
    assert key1 == key2

def test_cache_hit_and_miss():
    # Setup test DB connection
    conn = psycopg2.connect(DB_URL)
    try:
        with conn:
            with conn.cursor() as cur:
                # Clear previous cache entries for testing
                cur.execute("DELETE FROM prompt_cache;")
                
        # Insert a cache entry manually
        cache_key = compute_cache_key("1.0.0", "step1", {"prompt": "echo"})
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO prompt_cache (cache_key, model, input_tokens, output_tokens, response, cost_usd, tenant_id)
                    VALUES (%s, 'mock-model', 10, 20, '{"content": "cached output"}', 0.05, %s)
                    ON CONFLICT (cache_key) DO NOTHING;
                """, (cache_key, TENANT_ID))
                
        # Read it back and assert
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT model, cost_usd FROM prompt_cache WHERE cache_key = %s;", (cache_key,))
                row = cur.fetchone()
                assert row is not None
                assert row[0] == "mock-model"
                assert row[1] == 0.05
    finally:
        conn.close()
