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

import requests
import pyarrow as pa
from pyarrow import flight
import io
import time
import sys


def read_from_http_server(url="http://localhost:8000/"):
    """Read Arrow data from the HTTP server."""
    print(f"Connecting to HTTP server at {url}...")

    try:
        response = requests.get(url, stream=True)
        response.raise_for_status()

        # Get the content type
        content_type = response.headers.get("content-type", "")
        print(f"Content-Type: {content_type}")

        # Read the Arrow stream
        arrow_stream = pa.BufferReader(response.content)

        # Create a reader from the stream
        reader = pa.ipc.open_stream(arrow_stream)

        # Read all batches
        batches = []
        total_rows = 0
        max_batches = 100000

        while True:
            try:
                batch = reader.read_next_batch()
                if batch is None:
                    break
                batches.append(batch)
                total_rows += len(batch)

                # Print progress every 1000 batches
                if len(batches) % 1000 == 0:
                    print(f"Read {len(batches)} batches, {total_rows} rows so far...")

                # Stop after max_batches for testing
                if len(batches) >= max_batches:
                    print(f"Stopping after {max_batches} batches for testing...")
                    break
            except StopIteration:
                break

        print(f"HTTP Server: Read {len(batches)} batches, {total_rows} total rows")
        print(f"Schema: {batches[0].schema if batches else 'No data'}")

        return batches

    except requests.exceptions.ConnectionError:
        print("ERROR: Could not connect to HTTP server. Is it running on port 8000?")
        return []
    except Exception as e:
        print(f"ERROR reading from HTTP server: {e}")
        return []


def read_from_flight_server(location="grpc://localhost:8815"):
    """Read Arrow data from the Flight SQL server."""
    print(f"\nConnecting to Flight server at {location}...")

    try:
        # Create a Flight client
        client = flight.FlightClient(location)

        # Get flight info for the default descriptor
        descriptor = flight.FlightDescriptor.for_path("")
        flight_info = client.get_flight_info(descriptor)

        print(f"Flight Info: {flight_info.total_records} records")
        print(f"Schema: {flight_info.schema}")

        # Get the first endpoint
        endpoint = flight_info.endpoints[0]
        ticket = endpoint.ticket

        # Do get to retrieve data
        reader = client.do_get(ticket)

        # Read all batches - limit to first 100 for testing to avoid long wait
        batches = []
        total_rows = 0
        max_batches = 100000  # Limit for testing

        while True:
            try:
                chunk = reader.read_chunk()
                if chunk is None:
                    break
                batch = chunk.data
                batches.append(batch)
                total_rows += len(batch)

                # Print progress every 100 batches
                if len(batches) % 100 == 0:
                    print(f"Read {len(batches)} batches, {total_rows} rows so far...")

                # Stop after max_batches for testing
                if len(batches) >= max_batches:
                    print(f"Stopping after {max_batches} batches for testing...")
                    break

            except StopIteration:
                break

        print(f"Flight Server: Read {len(batches)} batches, {total_rows} total rows")

        return batches

    except Exception as e:
        print(f"ERROR reading from Flight server: {e}")
        return []


def compare_data(http_batches, flight_batches):
    """Compare data from both servers."""
    print("\n" + "=" * 60)
    print("COMPARISON RESULTS")
    print("=" * 60)

    if not http_batches and not flight_batches:
        print("No data from either server")
        return

    if not http_batches:
        print("No data from HTTP server")
        return

    if not flight_batches:
        print("No data from Flight server")
        return

    # Compare batch counts (limited comparison due to testing limits)
    print(f"HTTP batches (sampled): {len(http_batches)}")
    print(f"Flight batches: {len(flight_batches)}")

    # Compare total rows
    http_rows = sum(len(batch) for batch in http_batches)
    flight_rows = sum(len(batch) for batch in flight_batches)

    print(f"\nHTTP total rows (sampled): {http_rows}")
    print(f"Flight total rows: {flight_rows}")

    # Compare schemas
    http_schema = http_batches[0].schema if http_batches else None
    flight_schema = flight_batches[0].schema if flight_batches else None

    print(f"\nHTTP schema: {http_schema}")
    print(f"Flight schema: {flight_schema}")

    if http_schema == flight_schema:
        print("✓ Schemas match")
    else:
        print("❌ SCHEMA MISMATCH!")

    # Show sample data from both
    print(f"\nSample from HTTP server (first 5 rows):")
    if http_batches:
        http_table = pa.Table.from_batches([http_batches[0]])
        print(http_table.to_pandas().head())

    print(f"\nSample from Flight server (first 5 rows):")
    if flight_batches:
        flight_table = pa.Table.from_batches([flight_batches[0]])
        print(flight_table.to_pandas().head())

    print(f"\nNote: HTTP data limited to first {len(http_batches)} batches for testing")


def main():
    """Main function to test both servers."""
    print("Arrow HTTP & Flight Server Client Test")
    print("=" * 60)

    # Check if servers are running
    print("Checking server availability...")

    # Try to read from HTTP server
    start_time_http = time.time()
    http_batches = read_from_http_server()
    end_time_http = time.time()

    print("http took:", end_time_http - start_time_http)

    # Try to read from Flight server
    start_time_flght = time.time()
    flight_batches = read_from_flight_server()
    end_time_flight = time.time()
    print("flight took:", end_time_flight - start_time_flght)

    # Compare results
    compare_data(http_batches, flight_batches)

    print("\nTest complete!")


if __name__ == "__main__":
    main()
