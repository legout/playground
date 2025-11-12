#!/usr/bin/env python3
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
import struct

# SQL Info command IDs from Flight SQL specification
SQL_INFO_FLIGHT_SQL_SERVER_NAME = 0
SQL_INFO_FLIGHT_SQL_SERVER_VERSION = 1
SQL_INFO_FLIGHT_SQL_SERVER_ARROW_VERSION = 2
SQL_INFO_SQL_DIALECT = 4
SQL_INFO_READ_ONLY = 18

# Command types
CMD_STATEMENT_QUERY = b"CommandStatementQuery"
CMD_GET_SQL_INFO = b"CommandGetSqlInfo"


def GetPutData():
    """Generate test data - same as original server."""
    total_records = 100000000
    length = 4096
    ncolumns = 4
    schema = pa.schema(
        [("a", pa.int64()), ("b", pa.int64()), ("c", pa.int64()), ("d", pa.int64())]
    )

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

    return batches, schema


def encode_sql_info_value(value):
    """Encode SQL info value according to Flight SQL spec."""
    if isinstance(value, bool):
        return struct.pack("?", value)
    elif isinstance(value, str):
        return value.encode("utf-8")
    elif isinstance(value, int):
        return struct.pack("i", value)
    else:
        return str(value).encode("utf-8")


def create_sql_info_batch():
    """Create SQL info results for ADBC."""
    results = [
        (SQL_INFO_FLIGHT_SQL_SERVER_NAME, "Arrow Flight SQL Demo Server"),
        (SQL_INFO_FLIGHT_SQL_SERVER_VERSION, "1.0.0"),
        (SQL_INFO_FLIGHT_SQL_SERVER_ARROW_VERSION, pa.__version__),
        (SQL_INFO_SQL_DIALECT, "PARTITION"),
        (SQL_INFO_READ_ONLY, False),
    ]

    info_schema = pa.schema([("info_name", pa.uint32()), ("value", pa.binary())])

    info_data = []
    for info_id, value in results:
        encoded_value = encode_sql_info_value(value)
        info_data.append({"info_name": info_id, "value": encoded_value})

    return pa.record_batch(
        [
            pa.array([row["info_name"] for row in info_data], type=pa.uint32()),
            pa.array([row["value"] for row in info_data], type=pa.binary()),
        ],
        schema=info_schema,
    )


class FlightSQLServer(flight.FlightServerBase):
    """Minimal Flight SQL server compatible with ADBC."""

    def __init__(self, location="grpc://0.0.0.0:8815", **kwargs):
        super().__init__(location, **kwargs)
        self.location = location
        self.batches, self.schema = GetPutData()

    def do_get(self, context, ticket):
        """Handle data retrieval requests."""
        ticket_bytes = ticket.ticket

        # Handle SQL queries
        if ticket_bytes.startswith(CMD_STATEMENT_QUERY):
            try:
                # Simple parsing: extract query string
                query_len = struct.unpack("I", ticket_bytes[1:5])[0]
                query = ticket_bytes[5 : 5 + query_len].decode("utf-8")

                if query.upper().strip() == "SELECT 1":
                    result_schema = pa.schema([("col1", pa.int32())])
                    result_batch = pa.record_batch([[1]], schema=result_schema)
                    return flight.RecordBatchStream(result_batch)
                else:
                    # Return main dataset for SELECT queries
                    return flight.RecordBatchStream(pa.Table.from_batches(self.batches))
            except Exception:
                # Fallback to main dataset
                return flight.RecordBatchStream(pa.Table.from_batches(self.batches))

        # Handle SQL info requests
        elif ticket_bytes.startswith(CMD_GET_SQL_INFO):
            sql_info_batch = create_sql_info_batch()
            return flight.RecordBatchStream(pa.Table.from_batches([sql_info_batch]))

        # Default: return main dataset
        return flight.RecordBatchStream(pa.Table.from_batches(self.batches))

    def get_flight_info(self, context, descriptor):
        """Get flight info for datasets."""
        endpoints = [
            flight.FlightEndpoint(
                ticket=flight.Ticket(b"main_dataset"),
                locations=[self.location],
            )
        ]
        return flight.FlightInfo(
            self.schema,
            descriptor,
            endpoints,
            total_records=100000000,
            total_bytes=-1,
        )

    def get_flight_info_statement(self, context, query, parameters, metadata):
        """Get flight info for SQL queries - required by ADBC."""
        if query.upper().strip() == "SELECT 1":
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
            return flight.FlightInfo(
                self.schema,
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
            raise flight.FlightUnimplementedError(
                "Only SELECT statements are supported"
            )

    def do_get_statement(self, context, query, parameters, metadata):
        """Execute SQL statement - required by ADBC."""
        if query.upper().strip() == "SELECT 1":
            result_schema = pa.schema([("col1", pa.int32())])
            result_batch = pa.record_batch([[1]], schema=result_schema)
            return flight.RecordBatchStream(result_batch)
        elif "SELECT" in query.upper():
            return flight.RecordBatchStream(pa.Table.from_batches(self.batches))
        else:
            raise flight.FlightUnimplementedError(
                "Only SELECT statements are supported"
            )

    def get_flight_info_sql_info(self, context, metadata, descriptor):
        """Get flight info for SQL metadata queries."""
        sql_info_batch = create_sql_info_batch()
        return flight.FlightInfo(
            sql_info_batch.schema,
            descriptor,
            [
                flight.FlightEndpoint(
                    ticket=flight.Ticket(CMD_GET_SQL_INFO),
                    locations=[self.location],
                )
            ],
            total_records=5,  # Number of SQL info entries
            total_bytes=-1,
        )

    def do_get_sql_info(self, context, metadata, command):
        """Return SQL info data."""
        sql_info_batch = create_sql_info_batch()
        return flight.RecordBatchStream(pa.Table.from_batches([sql_info_batch]))

    def list_flights(self, context, criteria):
        """List available datasets."""
        yield flight.FlightInfo(
            self.schema,
            flight.FlightDescriptor.for_path("", "data"),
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
        """Handle actions - minimal implementation to avoid ADBC panic."""
        # ADBC Flight SQL client checks for action support but doesn't use it heavily
        # for basic queries. We provide a minimal response to avoid panics.
        yield b""


if __name__ == "__main__":
    server = FlightSQLServer()
    print(f"Starting Flight SQL server on {server.location}")
    print(f"ADBC connection string: grpc://localhost:8815")
    server.serve()
