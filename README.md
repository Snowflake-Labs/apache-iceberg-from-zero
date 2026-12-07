<!-- Copyright 2026 Snowflake Inc.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License. -->

# Apache Iceberg Course - Docker Setup

This Docker setup provides a complete, production-like environment for learning Apache Iceberg with:
- **RustFS**: A local S3-compatible object storage for table data
- **Polaris**: Apache Iceberg REST Catalog
- **Jupyter Notebook**: Interactive Python notebook with PySpark and Iceberg support
- **Trino**: Distributed SQL query engine

You should have found this repositories along with the course videos here (TODO LINK), please check them out if you haven't.

> **Note: MinIO → RustFS.** The course videos use **MinIO** for S3-compatible storage. This repository now uses **[RustFS](https://github.com/rustfs/rustfs)** instead, a replacement that speaks the same S3 API. When you follow along with a video:
> - Where the video shows `minio`, this environment uses `rustfs`. For example, the endpoint `http://minio:9000` is now `http://rustfs:9000`, and the data directory `./data/minio` is now `./data/rustfs`.
> - The web console is at http://localhost:9001/rustfs/console/ instead of http://localhost:9001, and it looks different from the MinIO console.
> - The credentials (`admin` / `password`), the `warehouse` bucket, and the table files you see are the same.

## Version Configuration

All versions are centrally managed in the `.env` file:

Current pinned versions:

- **Iceberg**: 1.10.0 (released September 5, 2025)
- **Spark**: 4.0.1 with Scala 2.13 (September 2, 2025)
- **Polaris**: latest
- **Trino**: 465

To update versions, simply edit the `.env` file and rebuild:

```bash
docker compose up -d --build
```

## Prerequisites

- Docker Desktop installed and running
- At least 8GB of RAM allocated to Docker
- At least 10GB of free disk space

## Quick Start

1. **Start all services**:
   ```bash
   docker compose up -d
   ```

2. **Wait for services to be ready** (approximately 1-2 minutes):
   ```bash
   docker compose logs -f
   ```
   Press `Ctrl+C` to stop following logs once services are running.

3. **Access the services**:
   - **Jupyter Notebook**: http://localhost:8888 (no password) - **Start here!**
   - **RustFS Console**: http://localhost:9001/rustfs/console/ (admin/password) - View your data
   - **Trino UI**: http://localhost:8080 (username: admin, no password)
   - **Polaris API**: http://localhost:8181

4. **Open the demo notebook**:
- Direct link: http://localhost:8888/lab/tree/work/E1.1%20-%20OpenLakehouse.ipynb
   - Run through the cells to see Iceberg with Polaris and RustFS

## Service Details

### RustFS (S3-Compatible Storage)

[RustFS](https://github.com/rustfs/rustfs) provides S3-compatible object storage for Iceberg table data.

**Configuration**:
- **API Port**: 9000
- **Console Port**: 9001
- **Username**: admin
- **Password**: password
- **Bucket**: warehouse
- **Data directory**: `./data/rustfs`

**Access the Console**:
- URL: http://localhost:9001/rustfs/console/
- Login with admin/password
- Browse the `warehouse` bucket to see your Iceberg table files

The `setup-bucket` service creates the `warehouse` bucket automatically on startup.

### Polaris Iceberg REST Catalog

The Polaris catalog provides a REST API for managing Iceberg table metadata. It's configured with in-memory persistence for Catalog entries and RustFS for table metadata.

**Configuration**:
- Port: 8181
- Data directory: `./data/polaris`
- Storage: RustFS S3 (s3://warehouse/)
- OAuth2 credentials automatically generated on first start

**Initialization**:
The Polaris catalog is automatically initialized with:
- S3 storage configuration pointing to RustFS
- OAuth2 credentials (root:s3cr3t defined in .env)

The `polaris-setup` service runs `bootstrap-catalog.sh` on startup to configure the catalog.

### Trino

Trino is configured with an Iceberg connector that connects to the Polaris catalog.

**Configuration**:
- Port: 8080
- Catalog: `iceberg` (connected to Polaris)
- Data directory: `./data/trino`
- Config files: `./trino/config/`

**Connect to Trino CLI**:
```bash
docker exec -it trino trino
```

**Example Trino queries**:
```sql
-- Show catalogs
SHOW CATALOGS;

-- Create a namespace
CREATE SCHEMA iceberg.demo;

-- Show schemas
SHOW SCHEMAS IN iceberg;

-- Create a table
CREATE TABLE iceberg.demo.test (
    id BIGINT,
    name VARCHAR
) WITH (format = 'PARQUET');

-- Insert data
INSERT INTO iceberg.demo.test VALUES (1, 'Alice'), (2, 'Bob');

-- Query data
SELECT * FROM iceberg.demo.test;
```

### Jupyter Notebook with PySpark

The Jupyter environment comes pre-configured with:
- PySpark with Iceberg support
- PyIceberg library
- Trino Python client
- Pandas, Matplotlib, Seaborn

**Access**:
- URL: http://localhost:8888
- Notebooks directory: `./notebooks`
- Data directory: `./data/jupyter`

**Catalog Configuration**:
- The demo notebook uses the **Polaris REST catalog** with **RustFS S3 storage**
- Metadata managed by Polaris (centralized, REST API)
- Table data stored in RustFS (s3://warehouse/)
- **This is a production-like pattern** - same architecture as using Polaris with real S3/Azure/GCS
- OAuth2 authentication configured automatically

**Sample notebook**: `E1.1 - OpenLakehouse.ipynb` is provided with examples of:
- Creating Iceberg tables
- Querying data
- ACID transactions
- Time travel
- Schema evolution
- Partitioning

## Data Persistence

All data is stored locally in the `./data` directory:
- `./data/rustfs`: RustFS object storage (Iceberg table data)
- `./data/polaris`: Polaris catalog metadata
- `./data/trino`: Trino working data
- `./data/jupyter`: Jupyter user data

This ensures that your data persists even when containers are stopped.

## Common Commands

**Start all services**:
```bash
docker compose up -d
```

**Stop all services**:
```bash
docker compose down
```

**View logs**:
```bash
# All services
docker compose logs -f

# Specific service
docker compose logs -f jupyter
docker compose logs -f trino
docker compose logs -f polaris
```

**Restart a service**:
```bash
docker compose restart jupyter
```

**Rebuild and restart (after config changes)**:
```bash
docker compose up -d --build
```

## Troubleshooting

### Services not starting

Check if ports are already in use:
```bash
# macOS/Linux
lsof -i :8888  # Jupyter
lsof -i :8080  # Trino
lsof -i :9000  # RustFS API
lsof -i :9001  # RustFS Console
lsof -i :8181  # Polaris
```

### Check service health

```bash
# Check if containers are running
docker compose ps

# Check specific service logs
docker compose logs jupyter
```

### Connection refused errors

- Make sure all services are fully started (check logs)
- Services may take 1-2 minutes to initialize
- Verify network connectivity: `docker network ls`

### Spark Session: `ConnectionRefusedError: [Errno 111] Connection refused`

If you see this error when initializing a Spark Session in a notebook, the Spark Connect server may have failed to start. Check the Docker container logs (`docker logs jupyter-spark`) for details. Common causes include insufficient Docker RAM or port conflicts. You can also try restarting the container (`docker compose restart jupyter`).

### SSL / Corporate Proxy Errors Downloading JARs

If you are on a corporate network with a proxy or firewall that intercepts HTTPS traffic, Spark may fail to download its dependency JARs at startup. You will typically see SSL certificate errors in `docker logs jupyter-spark`.

**Fix:** Pre-download the JARs on your host machine using the provided script:

```bash
./manual-download-dependencies.sh --insecure
```

The `--insecure` flag tells `curl` to skip SSL certificate verification. The JARs are saved to the `./jars/` directory and automatically mounted into the container on the next startup. Spark will use these local JARs instead of downloading from Maven Central.

After downloading, restart the services:
```bash
docker compose down
docker compose up -d
```

You should see `Using pre-downloaded JARs from /opt/spark-jars` in the Jupyter container logs.

### Permission errors

If you encounter permission errors with data directories:
```bash
chmod -R 755 data/
```

On Linux, the RustFS container runs as user `10001` and needs to own its data directory. If `docker compose logs rustfs` shows `Cannot create /data`, run:
```bash
mkdir -p data/rustfs
sudo chown -R 10001:10001 data/rustfs
```

### Reset everything

To start fresh:
```bash
docker compose down -v
rm -rf data/*
docker compose up -d --build
```

## Architecture

```
┌───────────────────────────┐                  ┌───────────────────────────┐
│    Spark Connect + Jupyter│                  │    Trino (port 8080)      │
│                           │                  │                           │
│ - Connect server (:15002) │                  │ - SQL Query Engine        │
│ - Jupyter Lab (:8888)     │                  │                           │
│                           │                  │                           │
└─────────────┬─────────────┘                  └─────────────┬─────────────┘
              │                                              │
              │\                                            /│
              │ \                                          / │
              │  \          ┌─────────────────┐          /  │
              │   \         │     Polaris     │         /   │
              │    \        │   REST Catalog  │        /    │
              │     └──────▶│   (port 8181)   │◀──────┘     │
              │             └────────┬────────┘             │
              │                      │                      │
              └──────────────────────┼──────────────────────┘
                                     │
                                     ▼
              ┌───────────────────────────────────────┐
              │        RustFS (S3-compatible)         │
              │         (ports 9000/9001)             │
              │      - Bucket: warehouse              │
              │      - Parquet data files             │
              │      - Metadata files                 │
              └───────────────────────────────────────┘

All table data stored in: RustFS s3://warehouse/
All metadata managed by: Polaris REST catalog
A single Spark Connect server runs in the Jupyter container; notebooks connect as thin clients
```

## Testing Notebooks

An automated test suite is available to validate all notebooks. See [TESTING.md](TESTING.md) for instructions.

```bash
pip install -r requirements-test.txt
pytest test_notebooks.py -v
```

## Additional Resources

- [Apache Iceberg Documentation](https://iceberg.apache.org/)
- [Polaris Catalog Documentation](https://github.com/apache/polaris)
- [Trino Iceberg Connector](https://trino.io/docs/current/connector/iceberg.html)
- [Spark Iceberg Integration](https://iceberg.apache.org/docs/latest/spark-getting-started/)

## Notes

- All services are configured to communicate via Docker's internal network (`iceberg-net`)
- The Jupyter notebook is configured without password for ease of use (not recommended for production)
- Polaris uses a default root password `admin123` (change for production use) 
- Polaris is also set up with "in-memory" persistence, in production this should be a permanent store

## Support

If you encounter issues:
1. Check the troubleshooting section above
2. Review service logs: `docker compose logs [service-name]`
3. Ensure your Docker has sufficient resources allocated
4. Try rebuilding: `docker compose up -d --build`

## License

Copyright (c) 2026 Snowflake Inc. All rights reserved.

Licensed under the [Apache 2.0 license](http://www.apache.org/licenses/LICENSE-2.0).