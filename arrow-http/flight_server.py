# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import pyarrow as pa
from pyarrow import flight
from random import randbytes
import socket
import subprocess
import sys
import os


def check_and_clear_port(port):
    """Check if port is in use and clear it if necessary."""
    try:
        # Check if port is in use
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(1)
        result = sock.connect_ex(("localhost", port))
        sock.close()

        if result == 0:
            print(f"⚠️  Port {port} is already in use. Attempting to clear...")
            try:
                # Try to kill processes using the port
                result = subprocess.run(
                    ["lsof", "-ti", f":{port}"], capture_output=True, text=True
                )
                if result.returncode == 0:
                    pids = result.stdout.strip().split("\n")
                    for pid in pids:
                        if pid:
                            try:
                                os.kill(int(pid), 9)
                                print(f"✅ Killed process {pid} using port {port}")
                            except (OSError, ValueError):
                                pass
                else:
                    print(f"❌ Could not find processes using port {port}")

                # Wait a moment for the port to be released
                import time

                time.sleep(2)

                # Check again
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(1)
                result = sock.connect_ex(("localhost", port))
                sock.close()

                if result == 0:
                    print(f"❌ Port {port} is still in use. Please manually clear it.")
                    return False
                else:
                    print(f"✅ Port {port} is now available")
                    return True
            except FileNotFoundError:
                print(f"⚠️  lsof command not available on this system")
                print(f"❌ Please manually clear port {port}")
                return False
        else:
            print(f"✅ Port {port} is available")
            return True
    except Exception as e:
        print(f"⚠️  Error checking port {port}: {e}")
        return False


schema = pa.schema(
    [("a", pa.int64()), ("b", pa.int64()), ("c", pa.int64()), ("d", pa.int64())]
)


def GetPutData():
    total_records = 100000000
    length = 4096
    ncolumns = 4

    arrays = []

    for x in range(0, ncolumns):
        buffer = pa.py_buffer(randbytes(length * 8))
        arrays.append(
            pa.Int64Array.from_buffers(pa.int64(), length, [None, buffer], null_count=0)
        )

    batch = pa.record_batch(arrays, schema)
    batches = []

    records = 0
    while records < total_records:
        if records + length > total_records:
            last_length = total_records - records
            batches.append(batch.slice(0, last_length))
            records += last_length
        else:
            batches.append(batch)
            records += length

    return batches


def sql_info_results():
    """Generate standard SQL info results for Flight SQL compatibility."""
    # SQL Info command IDs (standard Flight SQL constants)
    SQL_INFO_FLIGHT_SQL_SERVER_NAME = 0
    SQL_INFO_FLIGHT_SQL_SERVER_VERSION = 1
    SQL_INFO_FLIGHT_SQL_SERVER_ARROW_VERSION = 2
    SQL_INFO_SQL_DIALECT = 4
    SQL_INFO_READ_ONLY = 18

    return [
        (SQL_INFO_FLIGHT_SQL_SERVER_NAME, "Arrow Flight SQL Demo Server"),
        (SQL_INFO_FLIGHT_SQL_SERVER_VERSION, "1.0.0"),
        (SQL_INFO_FLIGHT_SQL_SERVER_ARROW_VERSION, pa.__version__),
        (SQL_INFO_SQL_DIALECT, "PARTITION"),
        (SQL_INFO_READ_ONLY, False),
    ]


class FlightSQLServer(flight.FlightServerBase):
    def __init__(self, location="grpc://0.0.0.0:8815", **kwargs):
        super().__init__(location, **kwargs)
        self.location = location
        self.batches = GetPutData()
        self.prepared_statements = {}

    def do_get(self, context, ticket):
        return flight.RecordBatchStream(pa.Table.from_batches(self.batches))

    def get_flight_info(self, context, descriptor):
        endpoints = [
            flight.FlightEndpoint(
                ticket=flight.Ticket(b""),
                locations=[self.location],
            )
        ]
        return flight.FlightInfo(
            schema,
            descriptor,
            endpoints,
            total_records=100000000,
            total_bytes=-1,
        )

    def get_flight_info_statement(self, context, query, parameters, metadata):
        """Get flight info for a SQL statement - required for ADBC."""
        # Handle pseudo-SQL queries that ADBC might send
        if query.upper().strip() == "SELECT 1":
            # Return a simple response for the test query
            result_schema = pa.schema([("col1", pa.int32())])

            return flight.FlightInfo(
                result_schema,
                flight.FlightDescriptor.for_command(query.encode()),
                [
                    flight.FlightEndpoint(
                        ticket=flight.Ticket(query.encode()),
                        locations=[self.location],
                    )
                ],
                total_records=1,
                total_bytes=-1,
            )
        elif "SELECT" in query.upper():
            # For any SELECT query, return our main dataset
            return flight.FlightInfo(
                schema,
                flight.FlightDescriptor.for_command(query.encode()),
                [
                    flight.FlightEndpoint(
                        ticket=flight.Ticket(query.encode()),
                        locations=[self.location],
                    )
                ],
                total_records=100000000,
                total_bytes=-1,
            )
        else:
            # For other queries, raise not implemented
            raise flight.FlightUnimplementedError(
                "Only SELECT statements are supported"
            )

    def do_get_statement(self, context, query, parameters, metadata):
        """Execute a SQL statement and return results - required for ADBC."""
        if query.upper().strip() == "SELECT 1":
            # Return test data
            result_schema = pa.schema([("col1", pa.int32())])
            result_batch = pa.record_batch([[1]], schema=result_schema)
            return flight.RecordBatchStream(result_batch)
        elif "SELECT" in query.upper():
            # Return our main dataset for SELECT queries
            return flight.RecordBatchStream(pa.Table.from_batches(self.batches))
        else:
            raise flight.FlightUnimplementedError(
                "Only SELECT statements are supported"
            )

    def get_sql_info(self, context, metadata):
        """Get SQL info - required for ADBC Flight SQL."""
        results = sql_info_results()
        info_schema = pa.schema(
            [
                ("info_name", pa.uint32()),
                ("value", pa.binary()),
            ]
        )

        # Build the result table with proper encoding
        info_data = []
        for key, value in results:
            if isinstance(value, bool):
                # Encode boolean as 1 byte
                encoded_value = (1 if value else 0).to_bytes(1, byteorder="little")
            elif isinstance(value, str):
                # Encode string as UTF-8
                encoded_value = value.encode("utf-8")
            elif isinstance(value, int):
                # Encode int as 4 bytes
                encoded_value = value.to_bytes(4, byteorder="little", signed=True)
            else:
                # Default to string representation
                encoded_value = str(value).encode("utf-8")

            info_data.append({"info_name": key, "value": encoded_value})

        return flight.RecordBatchStream(
            pa.Table.from_pylist(info_data, schema=info_schema)
        )

    def get_flight_info_sql_info(self, context, metadata, descriptor):
        """Get flight info for SQL info query."""
        return flight.FlightInfo(
            pa.schema(
                [
                    ("info_name", pa.uint32()),
                    ("value", pa.binary()),
                ]
            ),
            descriptor,
            [
                flight.FlightEndpoint(
                    ticket=flight.Ticket(descriptor.command),
                    locations=[self.location],
                )
            ],
            total_records=len(sql_info_results()),
            total_bytes=-1,
        )

    def do_get_sql_info(self, context, metadata, command):
        """Get SQL info results."""
        return self.get_sql_info(context, metadata)

    def list_flights(self, context, criteria):
        """List available flights - helps ADBC discover datasets."""
        # Return our dataset as available
        yield flight.FlightInfo(
            schema,
            flight.FlightDescriptor.for_path("data"),
            [
                flight.FlightEndpoint(
                    ticket=flight.Ticket(b"main_dataset"),
                    locations=[self.location],
                )
            ],
            total_records=100000000,
            total_bytes=-1,
        )

    def do_action(self, context, action):
        """Handle Flight actions - required by protocol but not used by basic Flight SQL."""
        # For now, just acknowledge the action without processing
        # ADBC primarily uses GetFlightInfo/DoGet, not DoAction for queries
        yield b""


if __name__ == "__main__":
    # Clear port 8815 before starting
    PORT = 8815
    if check_and_clear_port(PORT):
        server = FlightSQLServer()
        print(f"Starting Flight SQL server on {server.location}")
        server.serve()
    else:
        print(f"❌ Cannot start Flight SQL server - port {PORT} not available")
        print(f"Please manually clear the port and try again")
        sys.exit(1)
