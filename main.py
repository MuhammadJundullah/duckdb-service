import os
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

    conn.execute(f"""
        ATTACH {env('ICEBERG_WAREHOUSE')} AS lake (
            TYPE iceberg,
            ENDPOINT {env('ICEBERG_REST_URI')},
            AUTHORIZATION_TYPE 'none',
            ACCESS_DELEGATION_MODE 'none'
        )
    """)

    app.state.conn = conn

    print("DuckDB connected to Iceberg!")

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
    allow_headers=["Content-Type", "X-API-Key"],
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

            print(f"Executing SQL: {sql}", flush=True)

            result = conn.execute(sql, params or [])
            columns = [col[0] for col in result.description]
            rows = result.fetchall()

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


def validate_read_only(sql):
    """The browser is a query console, so do not expose write access here."""
    statement = sql.strip().rstrip(";").strip()
    if not statement:
        raise HTTPException(status_code=400, detail="SQL query cannot be empty.")

    # DuckDB supports comments before a statement. Remove them before checking
    # the first keyword; this is only a guardrail, not a SQL parser.
    while statement.startswith("--"):
        newline = statement.find("\n")
        if newline == -1:
            raise HTTPException(status_code=400, detail="SQL query cannot be empty.")
        statement = statement[newline + 1:].lstrip()

    first_keyword = statement.split(None, 1)[0].upper()
    allowed = {"SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "SUMMARIZE"}
    if first_keyword not in allowed:
        raise HTTPException(
            status_code=400,
            detail="Only read-only SQL is allowed (SELECT, WITH, SHOW, DESCRIBE, EXPLAIN)."
        )

    return statement


@app.get("/health")
def health():
    return {"status": "healthy"}


@app.post("/query")
def query(
    request: QueryRequest,
    x_api_key: str = Header(default="")
):
    authenticate(x_api_key)
    sql = validate_read_only(request.sql)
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
