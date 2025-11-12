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
import io

# SQL Info command IDs from Flight SQL specification
SQL_INFO_FLIGHT_SQL_SERVER_NAME = 0
SQL_INFO_FLIGHT_SQL_SERVER_VERSION = 1
SQL_INFO_FLIGHT_SQL_SERVER_ARROW_VERSION = 2
SQL_INFO_FLIGHT_SQL_SERVER_READ_ONLY = 3
SQL_INFO_SQL_DIALECT = 4
SQL_INFO_READ_ONLY = 18

# Command types for Flight SQL
CMD_STATEMENT_QUERY = b"CommandStatementQuery"
CMD_GET_SQL_INFO = b"CommandGetSqlInfo"


def GetPutData():
    total_records = 100000000
    length = 4096
    ncolumns = 4

    arrays = []
    schema = pa.schema(
        [("a", pa.int64()), ("b", pa.int64()), ("c", pa.int64()), ("d", pa.int64())]
    )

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


def encode_sql_info_response(info_id, value):
    """Encode SQL Info response value according to Flight SQL spec."""
    # Flight SQL uses a dense_union with variant encoding
    # For simplicity, we'll use the binary format which is most compatible
    if isinstance(value, str):
        return value.encode("utf-8")
    elif isinstance(value, bool):
        return struct.pack("?", value)
    elif isinstance(value, int):
        return struct.pack("i", value)
    else:
        return str(value).encode("utf-8")


def create_sql_info_results():
    """Create SQL info results that ADBC expects."""
    results = [
        (SQL_INFO_FLIGHT_SQL_SERVER_NAME, "Arrow Flight SQL Demo Server"),
        (SQL_INFO_FLIGHT_SQL_SERVER_VERSION, "1.0.0"),
        (SQL_INFO_FLIGHT_SQL_SERVER_ARROW_VERSION, pa.__version__),
        (SQL_INFO_FLIGHT_SQL_SERVER_READ_ONLY, False),
        (SQL_INFO_SQL_DIALECT, "PARTITION"),
    ]
    return results


def create_sql_info_batch():
    """Create a properly encoded SQL info batch."""
    results = create_sql_info_results()

    # Schema for SQL info response: info_name: uint32, value: dense_union
    # We'll use binary for the union to keep it simple and compatible
    info_schema = pa.schema(
        [
            ("info_name", pa.uint32()),
            ("value", pa.binary()),
        ]
    )

    info_data = []
    for info_id, value in results:
        encoded_value = encode_sql_info_response(info_id, value)
        info_data.append({"info_name": info_id, "value": encoded_value})

    return pa.record_batch(
        [
            pa.array([row["info_name"] for row in info_data], type=pa.uint32()),
            pa.array([row["value"] for row in info_data], type=pa.binary()),
        ],
        schema=info_schema,
    )


def encode_flight_sql_command(command_type, **kwargs):
    """Encode a Flight SQL command."""
    # For minimal compatibility, we return simple encodings
    # that ADBC can recognize

    if command_type == CMD_STATEMENT_QUERY:
        # CommandStatementQuery: query: string, transaction_id: optional bytes
        query = kwargs.get("query", "")
        # Simple encoding: 1 byte type + length-prefixed string
        encoded = b"\x01" + struct.pack("I", len(query)) + query.encode("utf-8")
        return encoded

    elif command_type == CMD_GET_SQL_INFO:
        # CommandGetSqlInfo: repeated uint32 info
        info_ids = kwargs.get("info_ids", [])
        encoded = b"\x02"
        for info_id in info_ids:
            encoded += struct.pack("I", info_id)
        return encoded

    return b""


class FlightSQLMinimalServer(flight.FlightServerBase):
    """Minimal Flight SQL server that works with ADBC."""

    def __init__(self, location="grpc://0.0.0.0:8815"):
        super().__init__(location)
        self.batches, self.schema = GetPutData()

    def do_get(self, context, ticket):
        """Handle data retrieval."""
        ticket_bytes = ticket.ticket

        if ticket_bytes == b"main_dataset":
            return flight.RecordBatchStream(pa.Table.from_batches(self.batches))
        elif ticket_bytes.startswith(CMD_STATEMENT_QUERY):
            # Extract query from ticket
            try:
                # Skip command type byte
                query_len = struct.unpack("I", ticket_bytes[1:5])[0]
                query = ticket_bytes[5 : 5 + query_len].decode("utf-8")

                if query.upper().strip() == "SELECT 1":
                    # Return test query result
                    result_schema = pa.schema([("col1", pa.int32())])
                    result_batch = pa.record_batch([[1]], schema=result_schema)
                    return flight.RecordBatchStream(result_batch)
                else:
                    # Return our main dataset for any SELECT query
                    return flight.RecordBatchStream(pa.Table.from_batches(self.batches))
            except Exception:
                return flight.RecordBatchStream(pa.Table.from_batches(self.batches))
        elif ticket_bytes == CMD_GET_SQL_INFO:
            # Return SQL info
            sql_info_batch = create_sql_info_batch()
            return flight.RecordBatchStream(pa.Table.from_batches([sql_info_batch]))
        else:
            # Default: return main dataset
            return flight.RecordBatchStream(pa.Table.from_batches(self.batches))

    def get_flight_info(self, context, descriptor):
        """Get flight info for a dataset."""

        if descriptor.descriptor_type == flight.DescriptorType.CMD:
            # Handle commands
            command = descriptor.command

            if command.startswith(CMD_STATEMENT_QUERY):
                # SQL query
                result_schema = self.schema

                return flight.FlightInfo(
                    result_schema,
                    descriptor,
                    [
                        flight.FlightEndpoint(
                            ticket=ticket,
                            locations=[self.location],
                        )
                        for ticket in [
                            flight.Ticket(command),
                        ]
                    ],
                    total_records=100000000,
                    total_bytes=-1,
                )
            elif command.startswith(CMD_GET_SQL_INFO):
                # SQL info request
                info_batch = create_sql_info_batch()

                return flight.FlightInfo(
                    info_batch.schema,
                    descriptor,
                    [
                        flight.FlightEndpoint(
                            ticket=flight.Ticket(CMD_GET_SQL_INFO),
                            locations=[self.location],
                        )
                    ],
                    total_records=len(create_sql_info_results()),
                    total_bytes=-1,
                )
            else:
                # Try to parse as SQL query
                try:
                    # Assume it's a raw SQL string
                    query = command.decode("utf-8")

                    if query.upper().strip().startswith("SELECT"):
                        return flight.FlightInfo(
                            self.schema,
                            descriptor,
                            [
                                flight.FlightEndpoint(
                                    ticket=flight.Ticket(flight_sql_command),
                                    locations=[self.location],
                                )
                                for flight_sql_command in [
                                    encode_flight_sql_command(
                                        CMD_STATEMENT_QUERY, query=query
                                    ),
                                ]
                            ],
                            total_records=100000000,
                            total_bytes=-1,
                        )
                except Exception:
                    pass

        # Default: return main dataset
        return flight.FlightInfo(
            self.schema,
            descriptor,
            [
                flight.FlightEndpoint(
                    ticket=flight.Ticket(b"main_dataset"),
                    locations=[self.location],
                )
            ],
            total_records=100000000,
            total_bytes=-1,
        )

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


if __name__ == "__main__":
    server = FlightSQLMinimalServer()
    print(f"Starting minimal Flight SQL server on {server.location}")
    print("ADBC connection string: grpc://localhost:8815")
    server.serve()
