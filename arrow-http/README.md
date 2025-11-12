
# Arrow HTTP & Flight SQL Servers

A demonstration project showcasing Apache Arrow data streaming through both HTTP/REST and Flight SQL protocols using PyArrow.

## Overview

This project implements two servers that serve identical Arrow data (100M records with 4 int64 columns) using different protocols:

- **HTTP Server**: Streams Arrow IPC format via HTTP using FastAPI and StreamingResponse
- **Flight SQL Server**: Serves data through Apache Flight SQL protocol using gRPC

Both servers generate the same random data and provide efficient columnar data access for Arrow-compatible clients.

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Data Generation                         │
│  100M records, 4 columns (a,b,c,d), 4096 rows per batch     │
└─────────────────────────────────────────────────────────────┘
                              │
         ┌────────────────────┼────────────────────┐
         │                    │                    │
┌────────▼───────┐    ┌────────▼────────┐    ┌────▼────────────┐
│  HTTP Server   │    │ Flight SQL      │    │  Client Test    │
│  FastAPI +     │    │ Server          │    │  Script         │
│  Streaming     │    │ PyArrow Flight  │    │                 │
│  Response      │    │ gRPC            │    │                 │
│  Port: 8000    │    │ Port: 8815      │    │                 │
└────────────────┘    └─────────────────┘    └─────────────────┘
         │                    │                    │
         └────────────────────┼────────────────────┘
                              │
                    ┌─────────▼──────────┐
                    │   Arrow IPC        │
                    │   Streaming        │
                    │   Protocol         │
                    └────────────────────┘
```

## Prerequisites

- Python 3.8+
- pip or conda for dependency management

## Installation

1. Clone or navigate to the project directory:
   ```bash
   cd arrow-http
   ```

2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

## Quick Start

### Start Both Servers

```bash
python start_servers.py
```

This starts both servers and shows their status.

### Start Individual Servers

**HTTP Server only:**
```bash
python start_servers.py --http-only
```

**Flight SQL Server only:**
```bash
python start_servers.py --flight-only
```

### Test the Servers

In a new terminal, run the client test:
```bash
python client_test.py
```

### Manual Server Startup

**HTTP Server:**
```bash
uvicorn server:app --host 0.0.0.0 --port 8000
```

**Flight SQL Server:**
```bash
python flight_sql_server.py
```

## File Structure

```
arrow-http/
├── server.py              # HTTP server implementation
├── flight_sql_server.py   # Flight SQL server implementation
├── client_test.py         # Client test script
├── start_servers.py       # Server management script
├── requirements.txt       # Python dependencies
└── README.md             # This file
```

## API Endpoints

### HTTP Server
- **URL**: `http://localhost:8000/`
- **Method**: GET
- **Content-Type**: `application/vnd.apache.arrow.stream`
- **Response**: Stream of Arrow IPC format data

### Flight SQL Server
- **Protocol**: gRPC
- **Location**: `grpc://localhost:8815`
- **Interface**: Apache Flight SQL
- **Commands**: SQL queries over Arrow Flight protocol

## Data Schema

Both servers generate data with the following schema:

```python
schema = pa.schema([
    ("a", pa.int64()),
    ("b", pa.int64()),
    ("c", pa.int64()),
    ("d", pa.int64())
])
```

**Data Characteristics:**
- **Total Records**: 100,000,000
- **Batch Size**: 4,096 rows per batch
- **Total Batches**: ~24,415
- **Column Types**: 64-bit integers
- **Data**: Randomly generated using `randbytes()`

## Client Usage

### Python Client Example

```python
import pyarrow as pa
import requests
from pyarrow import flight

# Read from HTTP server
response = requests.get('http://localhost:8000/', stream=True)
arrow_stream = pa.BufferReader(response.content)
reader = pa.ipc.open_stream(arrow_stream)

# Read all batches
while True:
    try:
        batch = reader.read_next_batch()
        if batch is None:
            break
        print(f"Batch: {len(batch)} rows")
    except StopIteration:
        break

# Read from Flight SQL server
client = flight.FlightClient("grpc://localhost:8815")
flight_info = client.get_flight_info(flight.FlightDescriptor.path(""))
reader = client.do_get(flight_info.endpoints[0].ticket)

# Process batches
for batch in reader:
    print(f"Batch: {len(batch)} rows")
```

### Command Line Usage

Use the included client test:
```bash
python client_test.py
```

This will:
1. Connect to both servers
2. Read all available data
3. Compare results
4. Display sample data

## Performance Considerations

### HTTP Server
- **Advantages**: Simple HTTP/REST interface, easy debugging, broad client compatibility
- **Performance**: Good for medium datasets, may have overhead with very large datasets
- **Use Cases**: Web applications, HTTP clients, debugging, testing

### Flight SQL Server  
- **Advantages**: High-performance gRPC protocol, efficient streaming, SQL interface
- **Performance**: Excellent for large datasets, optimized for columnar data
- **Use Cases**: High-throughput applications, Arrow-native clients, SQL-based queries

### Data Streaming
Both servers stream data efficiently:
- **Batch Processing**: Data split into manageable 4KB batches
- **Memory Efficient**: Streaming avoids loading entire dataset into memory
- **Arrow Format**: Native Arrow IPC streaming format for maximum compatibility

## Development

### Adding New Endpoints

**HTTP Server** - Add to `server.py`:
```python
@app.get("/custom")
def custom_endpoint():
    return StreamingResponse(custom_generator(), media_type="application/vnd.apache.arrow.stream")
```

**Flight SQL Server** - Extend `FlightSQLServer` class:
```python
class CustomFlightServer(flight.FlightServerBase):
    def get_flight_info(self, context, descriptor):
        # Custom logic here
        pass
        
    def do_get(self, context, ticket):
        # Custom data retrieval
        pass
```

### Modifying Data Schema

Update the schema and `GetPutData()` function in both server files:
```python
schema = pa.schema([
    ("column1", pa.int32()),
    ("column2", pa.string())
    # Add new columns...
])
```

## Troubleshooting

### ADBC Connection Issues

If you encounter a Go panic when connecting with ADBC:

```
FlightSQL driver panicked, stack traces...
```

**Solution**: The server has been updated to implement full Flight SQL protocol. Use `flight_sql_adbc.py` instead of the basic Flight server:

```bash
# Use the ADBC-compatible server
python flight_sql_adbc.py

# Then connect with ADBC
import adbc_driver_flightsql.dbapi
conn = adbc_driver_flightsql.dbapi.connect("grpc://localhost:8815")
```

Common issues:
1. **TypeAssertionError**: The ADBC driver expects Flight SQL methods. Ensure you're using `flight_sql_adbc.py` which implements:
   - `get_flight_info_statement()` - for SQL queries
   - `do_get_statement()` - to execute SQL
   - `get_sql_info()` - server capability discovery
   - `do_action()` - minimal action handler

2. **Connection refused**: Verify the server is running on port 8815
   ```bash
   lsof -ti:8815  # Should show a Python process
   ```

3. **Server not Flight SQL compatible**: Check server logs for errors. The minimal Flight SQL server should start with:
   ```
   Starting Flight SQL server on grpc://0.0.0.0:8815
   ADBC connection string: grpc://localhost:8815
   ```

### Server Won't Start
1. Check if ports 8000 and 8815 are available
2. Verify Python dependencies are installed
3. Check for Python version compatibility (3.8+)

### Connection Refused
1. Ensure servers are running
2. Check firewall settings
3. Verify correct host/port combinations

### Memory Issues
1. Reduce `total_records` in data generation
2. Decrease batch size for memory-constrained environments
3. Monitor system resources during streaming

### Client Connection Issues
1. Verify server URLs/protocols
2. Check network connectivity
3. Ensure Arrow libraries are compatible

## Dependencies

**Core:**
- `pyarrow>=14.0.0` - Apache Arrow implementation
- `fastapi>=0.104.0` - HTTP framework
- `uvicorn[standard]>=0.24.0` - ASGI server

**Client Testing:**
- `requests>=2.31.0` - HTTP client for testing

## License

Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.

## Contributing

This is a demonstration project for learning Apache Arrow streaming protocols. Feel free to extend it with:
- Additional Flight SQL endpoints
- Different data formats
- Performance optimizations
- Authentication mechanisms
- SQL query processing

For Apache Arrow development, see: https://arrow.apache.org/