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

"""
Test script for ADBC Flight SQL connection.
This script tests connecting to the Arrow Flight SQL server using ADBC.
Make sure the Flight SQL server is running on grpc://localhost:8815 before running this test.
"""

import sys
import traceback


def test_adbc_connection():
    """Test ADBC connection to the Flight SQL server."""
    print("=" * 60)
    print("🔬 Testing ADBC Flight SQL Connection")
    print("=" * 60)
    print()
    print("Make sure flight_server.py is running on port 8815!")
    print()

    # Check if adbc_driver_flightsql is available
    try:
        import adbc_driver_flightsql.dbapi as dbapi

        print("✅ adbc_driver_flightsql.dbapi imported successfully")
    except ImportError as e:
        print(f"⚠️  adbc_driver_flightsql not available: {e}")
        print()
        print("📝 Skipping ADBC test - package not installed")
        print()
        print("To install:")
        print("  pip install adbc-driver-flightsql")
        print("  # or")
        print("  pip install adbc-driver-flightsql[dbapi]")
        print()
        print("✅ Test will be marked as skipped (not failed)")
        return True  # Return True to indicate graceful skip

    # Connection parameters
    connection_uri = "grpc://localhost:8815"
    print(f"📡 Attempting to connect to: {connection_uri}")
    print("Note: This requires a Flight SQL server, not just basic Arrow Flight")
    print()

    conn = None
    try:
        # Attempt connection
        print("🔄 Establishing connection...")
        conn = dbapi.connect(connection_uri)
        print("✅ Connection established successfully!")
        print()

        # Test simple query
        print("📝 Testing query execution...")
        print("Query: SELECT 1")
        print()

        with conn.cursor() as cursor:
            cursor.execute("SELECT 1")
            result = cursor.fetch_arrow_table()
            print("✅ Query executed successfully!")
            print(f"📊 Result schema: {result.schema}")
            print(f"📈 Row count: {result.num_rows}")
            print()
            print("Sample data:")
            print(result.to_pandas())

        return True

    except Exception as e:
        print(f"❌ Connection or query failed: {e}")
        print()
        print("🔍 Detailed error information:")
        traceback.print_exc()
        print()
        print("💡 Troubleshooting tips:")
        print("1. Ensure the Flight SQL server is running on port 8815")
        print(
            "2. Verify the server implements Flight SQL protocol (not just basic Flight)"
        )
        print("3. Check server logs for errors")
        print(
            "4. Try connecting with pyarrow.flight first to verify basic connectivity"
        )
        return False

    finally:
        if conn:
            try:
                conn.close()
                print("🔒 Connection closed")
            except Exception as e:
                print(f"⚠️  Error closing connection: {e}")
        else:
            print("❌ No connection was established")


def test_pyarrow_flight_connection():
    """Test basic PyArrow Flight connection as fallback."""
    print()
    print("-" * 60)
    print("🔄 Testing basic PyArrow Flight connection (fallback)...")
    print("-" * 60)
    print()

    try:
        from pyarrow import flight

        client = flight.FlightClient("grpc://localhost:8815")

        # Try to list flights
        print("📡 Attempting to list flights...")
        flights = list(client.list_flights())
        print(f"✅ Successfully listed {len(flights)} flights")

        for info in flights:
            print(f"  - {info.descriptor}")

        return True

    except Exception as e:
        print(f"❌ PyArrow Flight connection also failed: {e}")
        traceback.print_exc()
        return False


def main():
    """Main test function."""
    success = test_adbc_connection()

    if not success:
        # Try fallback test
        fallback_success = test_pyarrow_flight_connection()

        if fallback_success:
            print()
            print("💡 PyArrow Flight works but ADBC fails.")
            print(
                "This suggests the server implements basic Flight but not full Flight SQL protocol."
            )
            print("ADBC requires Flight SQL implementation, not just Arrow Flight.")

    print()
    print("=" * 60)
    print("Test completed")
    print("=" * 60)

    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
