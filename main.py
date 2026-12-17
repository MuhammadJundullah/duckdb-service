import os
import secrets
import threading
import duckdb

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
    with lock:
        conn = app.state.conn
        result = conn.execute(sql, params or [])
        columns = [col[0] for col in result.description]
        rows = result.fetchall()

        return {
            "columns": columns,
            "rows": rows,
            "row_count": len(rows)
        }


@app.get("/health")
def health():
    return {"status": "healthy"}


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