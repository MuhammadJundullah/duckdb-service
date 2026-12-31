import os
import re
import secrets
import threading
import duckdb
import traceback
from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel, Field

from fastapi import FastAPI, Header, HTTPException
from contextlib import asynccontextmanager
from fastapi.middleware.cors import CORSMiddleware

lock = threading.Lock()

def env(name):
    return "'" + os.environ[name].replace("'", "''") + "'"

@asynccontextmanager
async def lifespan(app: FastAPI):
    conn = duckdb.connect(":memory:")

    conn.execute("SET memory_limit='200MB'")
    conn.execute("SET threads=1")
    conn.execute("SET temp_directory='/tmp/duckdb'")
    conn.execute("SET max_temp_directory_size='1GB'")
    conn.execute("SET preserve_insertion_order=false")

    conn.execute("LOAD httpfs")
    conn.execute("LOAD iceberg")

    conn.execute(f"""
        CREATE SECRET datalake_s3 (
            TYPE s3,
            KEY_ID {env('S3_ACCESS_KEY')},
            SECRET {env('S3_SECRET_KEY')},
            REGION 'us-east-1',
            ENDPOINT {env('S3_ENDPOINT')},
            URL_STYLE 'path',
            USE_SSL true
        )
    """)

    # DuckDB otherwise treats an s3:// warehouse URI as a read-only remote file.
    read_only = not os.environ.get("SQL_WRITE_KEY", "").strip()
    conn.execute(f"""
        ATTACH {env('ICEBERG_WAREHOUSE')} AS lake (
            TYPE iceberg,
            READ_ONLY {read_only},
            ENDPOINT {env('ICEBERG_REST_URI')},
            AUTHORIZATION_TYPE 'none',
            ACCESS_DELEGATION_MODE 'none'
        )
    """)

    app.state.conn = conn

    readonly = conn.execute(
        "SELECT readonly FROM duckdb_databases() WHERE database_name = 'lake'"
    ).fetchone()[0]
    print(f"DuckDB {duckdb.__version__} connected to Iceberg: lake readonly={readonly}")

    yield

    conn.close()


app = FastAPI(
    title="DuckDB Query Service",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "https://duckdb-frontend.netlify.app"
    ],
    allow_credentials=False,
    allow_methods=["GET", "POST"],
    allow_headers=["Content-Type", "X-API-Key", "X-SQL-Write-Key"],
)

def authenticate(api_key):
    if not secrets.compare_digest(
        api_key or "", os.environ["API_KEY"]
    ):
        raise HTTPException(
            status_code=401,
            detail="Unauthorized"
        )


def execute(sql, params=None):
    try:
        with lock:
            conn = app.state.conn

            result = conn.execute(sql, params or [])
            columns = [col[0] for col in result.description or []]
            rows = result.fetchall() if columns else []

            print(f"Fetched {len(rows)} rows", flush=True)

            return jsonable_encoder({
                "columns": columns,
                "rows": rows,
                "row_count": len(rows)
            })

    except Exception as e:
        traceback.print_exc()

        raise HTTPException(
            status_code=500,
            detail=f"Query execution failed: {e}"
        )


class QueryRequest(BaseModel):
    sql: str = Field(min_length=1, max_length=100_000)


def validate_query(sql, write_key):
    # All editor requests share one connection. Protect the entire editor
    # when writes are enabled, including queries that can inspect session state.
    expected = os.environ.get("SQL_WRITE_KEY", "").strip()
    if expected and not secrets.compare_digest(write_key.encode(), expected.encode()):
        raise HTTPException(403, "Masukkan SQL write key yang benar untuk Run SQL.")

    try:
        statements = duckdb.extract_statements(sql)
    except duckdb.Error as exc:
        raise HTTPException(400, str(exc)) from exc
    if len(statements) != 1:
        raise HTTPException(400, "Jalankan satu perintah SQL setiap kali.")

    kind = statements[0].type.name
    if kind == "SELECT":
        return
    if not expected:
        # EXPLAIN ANALYZE actually runs its argument.
        if kind == "EXPLAIN":
            match = re.match(r"EXPLAIN\s+(?:ANALYZE\s+)?(.+)", sql, re.I | re.S)
            try:
                inner = duckdb.extract_statements(match[1]) if match else []
            except duckdb.Error:
                inner = []
            if len(inner) == 1 and inner[0].type.name == "SELECT":
                return
        raise HTTPException(403, "Atur SQL_WRITE_KEY di Railway untuk mengaktifkan mode tulis.")
    if kind not in {"CREATE", "ALTER", "DROP", "INSERT", "UPDATE", "DELETE", "MERGE_INTO", "EXPLAIN"}:
        raise HTTPException(400, f"Perintah {kind} tidak didukung di editor.")


@app.get("/health")
def health():
    return {"status": "healthy"}


@app.post("/query")
def query(
    request: QueryRequest,
    x_api_key: str = Header(default=""),
    x_sql_write_key: str = Header(default="")
):
    authenticate(x_api_key)
    sql = request.sql.strip()
    validate_query(sql, x_sql_write_key)
    result = execute(sql)
    # Returning the normalized SQL makes it possible for the frontend to tie
    # the displayed result to the exact query that produced it.
    result["sql"] = sql
    return result


@app.get("/tables")
def tables(x_api_key: str = Header(default="")):
    authenticate(x_api_key)
    return execute("SHOW ALL TABLES")


@app.get("/logs")
def logs(
    limit: int = 100,
    x_api_key: str = Header(default="")
):
    authenticate(x_api_key)

    return execute("""
        SELECT *
        FROM lake.bronze.app_logs
        LIMIT ?
    """, [max(1, min(limit, 1000))])
