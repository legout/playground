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
# "language governing permissions and limitations" under the License.

import sys
import time
import subprocess
import threading
import signal
from pathlib import Path


def test_http_server_module():
    """Test that the HTTP server module can be imported and basic functions work."""
    print("Testing HTTP server module...")
    try:
        # Test import
        from http_server import app, GetPutData, schema

        print("  ✓ HTTP server module imports successfully")

        # Test data generation
        batches = GetPutData()
        print(f"  ✓ Data generation works: {len(batches)} batches created")

        # Test schema
        print(f"  ✓ Schema loaded: {len(schema)} columns")
        for field in schema:
            print(f"    - {field.name}: {field.type}")

        return True
    except Exception as e:
        print(f"  ✗ HTTP server test failed: {e}")
        return False


def test_flight_server_module():
    """Test that the Flight SQL server module can be imported and basic functions work."""
    print("\nTesting Flight SQL server module...")
    try:
        # Test import
        from flight_server import FlightSQLServer, GetPutData, schema

        print("  ✓ Flight SQL server module imports successfully")

        # Test server creation
        server = FlightSQLServer()
        print("  ✓ Flight SQL server instance created")
        print(f"  ✓ Server location: {server.location}")

        # Test data generation (same as HTTP)
        batches = server.batches
        print(f"  ✓ Data generation works: {len(batches)} batches created")

        # Test schema
        print(f"  ✓ Schema loaded: {len(schema)} columns")
        for field in schema:
            print(f"    - {field.name}: {field.type}")

        return True
    except Exception as e:
        print(f"  ✗ Flight SQL server test failed: {e}")
        return False


def test_http_server_startup():
    """Test that the HTTP server can actually start."""
    print("\nTesting HTTP server startup...")
    try:
        # Start uvicorn with a short timeout
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "http_server:app",
                "--host",
                "127.0.0.1",
                "--port",
                "8001",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        # Give it a moment to start
        time.sleep(3)

        # Check if it's still running
        if process.poll() is None:
            print("  ✓ HTTP server started successfully on port 8001")
            process.terminate()
            process.wait(timeout=5)
            return True
        else:
            stdout, stderr = process.communicate()
            print(f"  ✗ HTTP server failed to start")
            print(f"    stdout: {stdout}")
            print(f"    stderr: {stderr}")
            return False

    except Exception as e:
        print(f"  ✗ HTTP server startup test failed: {e}")
        return False


def test_flight_server_startup():
    """Test that the Flight SQL server can actually start."""
    print("\nTesting Flight SQL server startup...")
    try:
        # Start the flight server with a timeout
        process = subprocess.Popen(
            [sys.executable, "flight_server.py"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        # Give it a moment to start
        time.sleep(3)

        # Check if it's still running
        if process.poll() is None:
            print("  ✓ Flight SQL server started successfully")
            process.terminate()
            process.wait(timeout=5)
            return True
        else:
            stdout, stderr = process.communicate()
            print(f"  ✗ Flight SQL server failed to start")
            print(f"    stdout: {stdout}")
            print(f"    stderr: {stderr}")
            return False

    except Exception as e:
        print(f"  ✗ Flight SQL server startup test failed: {e}")
        return False


def main():
    """Main test function."""
    print("Arrow HTTP & Flight SQL Server Quick Test")
    print("=" * 50)

    # Test module imports and basic functionality
    http_module_ok = test_http_server_module()
    flight_module_ok = test_flight_server_module()

    # Test actual server startup (optional, can be slow)
    print("\n" + "=" * 50)
    startup_tests = input("Run server startup tests? (y/N): ").lower().strip()

    http_startup_ok = True
    flight_startup_ok = True

    if startup_tests == "y":
        http_startup_ok = test_http_server_startup()
        flight_startup_ok = test_flight_server_startup()

    # Summary
    print("\n" + "=" * 50)
    print("TEST SUMMARY")
    print("=" * 50)

    results = [
        ("HTTP Module", http_module_ok),
        ("Flight SQL Module", flight_module_ok),
    ]

    if startup_tests == "y":
        results.extend(
            [
                ("HTTP Startup", http_startup_ok),
                ("Flight SQL Startup", flight_startup_ok),
            ]
        )

    all_passed = True
    for test_name, result in results:
        status = "PASS" if result else "FAIL"
        symbol = "✓" if result else "✗"
        print(f"{symbol} {test_name}: {status}")
        if not result:
            all_passed = False

    print("\n" + "=" * 50)
    if all_passed:
        print("🎉 All tests passed! Servers should work correctly.")
        print("\nTo start the servers, run:")
        print("  python start_servers.py")
    else:
        print("❌ Some tests failed. Check the errors above.")
        print("\nTroubleshooting:")
        print("1. Verify all dependencies are installed:")
        print("   pip install -r requirements.txt")
        print("2. Check Python version (3.8+ required)")
        print("3. Ensure no other processes are using ports 8000 or 8815")

    print("=" * 50)


if __name__ == "__main__":
    main()
