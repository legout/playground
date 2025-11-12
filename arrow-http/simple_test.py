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

import subprocess
import sys
import time
import requests
import pyarrow as pa
from pyarrow import flight
from pathlib import Path


class SimpleServerTest:
    """Simple test to verify both servers work correctly."""

    def __init__(self):
        self.project_root = Path(__file__).parent
        self.http_process = None
        self.flight_process = None

    def start_http_server(self):
        """Start the HTTP server."""
        print("🚀 Starting HTTP server...")
        try:
            self.http_process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "uvicorn",
                    "http_server:app",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    "8000",
                ],
                cwd=self.project_root,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            time.sleep(3)  # Give server time to start
            print("✅ HTTP server started")
            return True
        except Exception as e:
            print(f"❌ Failed to start HTTP server: {e}")
            return False

    def start_flight_server(self):
        """Start the Flight SQL server."""
        print("🚀 Starting Flight SQL server...")
        try:
            self.flight_process = subprocess.Popen(
                [sys.executable, "flight_server.py"],
                cwd=self.project_root,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            time.sleep(3)  # Give server time to start
            print("✅ Flight SQL server started")
            return True
        except Exception as e:
            print(f"❌ Failed to start Flight SQL server: {e}")
            return False

    def test_http_server(self):
        """Test the HTTP server by reading some data."""
        print("\n📡 Testing HTTP server...")
        try:
            response = requests.get("http://127.0.0.1:8000/", timeout=10)
            if response.status_code != 200:
                print(f"❌ HTTP server returned status {response.status_code}")
                return False

            # Read first few Arrow batches
            arrow_stream = pa.BufferReader(response.content)
            reader = pa.ipc.open_stream(arrow_stream)

            batches_read = 0
            total_rows = 0

            for i in range(5):  # Read first 5 batches max
                try:
                    batch = reader.read_next_batch()
                    if batch is None:
                        break
                    batches_read += 1
                    total_rows += len(batch)
                    if i == 0:  # Show first batch details
                        print(
                            f"  📊 First batch: {len(batch)} rows, schema: {list(batch.schema.names)}"
                        )
                except StopIteration:
                    break

            print(
                f"✅ HTTP server test passed: {batches_read} batches, {total_rows} rows"
            )
            return True

        except requests.exceptions.ConnectionError:
            print("❌ Could not connect to HTTP server")
            return False
        except Exception as e:
            print(f"❌ HTTP server test failed: {e}")
            return False

    def test_flight_server(self):
        """Test the Flight SQL server by reading some data."""
        print("\n🛩️  Testing Flight SQL server...")
        try:
            client = flight.FlightClient("grpc://127.0.0.1:8815")

            # Get flight info
            descriptor = flight.FlightDescriptor.for_path("")
            flight_info = client.get_flight_info(descriptor)
            print(f"  ℹ️  Flight info: {flight_info.total_records} total records")

            # Get data
            endpoint = flight_info.endpoints[0]
            reader = client.do_get(endpoint.ticket)

            batches_read = 0
            total_rows = 0

            for i in range(5):  # Read first 5 batches max
                try:
                    chunk = reader.read_chunk()
                    if chunk is None:
                        break
                    batch = chunk.data
                    batches_read += 1
                    total_rows += len(batch)
                    if i == 0:  # Show first batch details
                        print(
                            f"  📊 First batch: {len(batch)} rows, schema: {list(batch.schema.names)}"
                        )
                except StopIteration:
                    break

            print(
                f"✅ Flight SQL server test passed: {batches_read} batches, {total_rows} rows"
            )
            return True

        except Exception as e:
            print(f"❌ Flight SQL server test failed: {e}")
            return False

    def stop_servers(self):
        """Stop all servers."""
        print("\n🛑 Stopping servers...")

        if self.http_process:
            try:
                self.http_process.terminate()
                self.http_process.wait(timeout=5)
                print("✅ HTTP server stopped")
            except subprocess.TimeoutExpired:
                self.http_process.kill()
                print("🔪 HTTP server killed")
            except Exception as e:
                print(f"⚠️  Error stopping HTTP server: {e}")

        if self.flight_process:
            try:
                self.flight_process.terminate()
                self.flight_process.wait(timeout=5)
                print("✅ Flight SQL server stopped")
            except subprocess.TimeoutExpired:
                self.flight_process.kill()
                print("🔪 Flight SQL server killed")
            except Exception as e:
                print(f"⚠️  Error stopping Flight SQL server: {e}")

    def run_test(self):
        """Run the complete test."""
        print("🎯 Arrow HTTP & Flight SQL Server Simple Test")
        print("=" * 50)

        # Start servers
        if not self.start_http_server():
            return False

        if not self.start_flight_server():
            self.stop_servers()
            return False

        try:
            # Test servers
            http_ok = self.test_http_server()
            flight_ok = self.test_flight_server()

            # Summary
            print("\n" + "=" * 50)
            print("📋 TEST SUMMARY")
            print("=" * 50)

            results = [("HTTP Server", http_ok), ("Flight SQL Server", flight_ok)]

            all_passed = True
            for name, result in results:
                status = "PASS" if result else "FAIL"
                symbol = "✅" if result else "❌"
                print(f"{symbol} {name}: {status}")
                if not result:
                    all_passed = False

            if all_passed:
                print("\n🎉 All tests passed! Servers are working correctly.")
                print("\n💡 Usage:")
                print("  • HTTP server:   http://localhost:8000/")
                print("  • Flight server: grpc://localhost:8815")
                print("  • To start servers manually: python start_servers.py")
                print("  • Full client test: python client_test.py")
            else:
                print("\n❌ Some tests failed. Check the output above.")

            return all_passed

        finally:
            self.stop_servers()


def main():
    """Main function."""
    test = SimpleServerTest()
    success = test.run_test()
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
