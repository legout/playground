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
import signal
import threading
from pathlib import Path


class ADBCIntegrationTest:
    """Start both HTTP and Flight SQL servers for ADBC testing."""

    def __init__(self):
        self.project_root = Path(__file__).parent
        self.processes = []
        self.running = True

    def start_servers(self):
        """Start both servers in separate processes."""
        print("🚀 Starting servers for ADBC integration testing...")
        print("=" * 60)

        # Start HTTP server
        print("Starting HTTP server...")
        http_process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "http_server:app",
                "--host",
                "127.0.0.1",
                "--port",
                "8000",
                "--log-level",
                "info",
            ],
            cwd=self.project_root,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.processes.append(("HTTP", http_process))

        # Give HTTP server time to start
        time.sleep(2)

        # Start Flight SQL server
        print("Starting Flight SQL server...")
        flight_process = subprocess.Popen(
            [sys.executable, "flight_server.py"],
            cwd=self.project_root,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.processes.append(("FlightSQL", flight_process))

        # Give Flight server time to start
        time.sleep(3)

        # Check if processes are running
        all_running = True
        for name, process in self.processes:
            if process.poll() is not None:
                stdout, stderr = process.communicate()
                print(f"❌ {name} server failed to start!")
                print(f"stdout: {stdout}")
                print(f"stderr: {stderr}")
                all_running = False

        if not all_running:
            self.stop_servers()
            return False

        print("✅ Servers started successfully!")
        return True

    def print_connection_info(self):
        """Print connection information for ADBC testing."""
        print("\n" + "=" * 60)
        print("🔌 ADBC CONNECTION INFORMATION")
        print("=" * 60)
        print("HTTP Server:")
        print("  URL: http://localhost:8000/")
        print("  Use with: requests, curl, or any HTTP client")
        print()
        print("Flight SQL Server:")
        print("  URL: grpc://localhost:8815")
        print("  Use with: ADBC, pyarrow.flight, or Flight SQL clients")
        print()
        print("Python ADBC Example:")
        print("  import adbc_driver_flightsql.dbapi")
        print("  conn = adbc_driver_flightsql.dbapi.connect('grpc://localhost:8815')")
        print("  with conn.cursor() as cursor:")
        print("      cursor.execute('SELECT * FROM data')")
        print("      result = cursor.fetch_arrow_table()")
        print("      print(result)")
        print()
        print("PyArrow Flight Example:")
        print("  from pyarrow import flight")
        print("  client = flight.FlightClient('grpc://localhost:8815')")
        print("  descriptor = flight.FlightDescriptor.for_path('')")
        print("  info = client.get_flight_info(descriptor)")
        print("  reader = client.do_get(info.endpoints[0].ticket)")
        print("  data = reader.read_all()")
        print("  print(data)")
        print()
        print("To stop servers: Press Ctrl+C")
        print("=" * 60)

    def monitor_output(self):
        """Monitor server output in background threads."""

        def print_output(name, process):
            try:
                for line in iter(process.stdout.readline, ""):
                    if line:
                        print(f"[{name}] {line.strip()}")
                    if not self.running:
                        break
            except Exception:
                pass

        # Start monitoring threads
        threads = []
        for name, process in self.processes:
            thread = threading.Thread(target=print_output, args=(name, process))
            thread.daemon = True
            thread.start()
            threads.append(thread)

        return threads

    def stop_servers(self, signum=None, frame=None):
        """Stop all running servers."""
        if not self.running:
            return

        self.running = False
        print("\n🛑 Stopping servers...")

        for name, process in self.processes:
            if process.poll() is None:
                print(f"Stopping {name} server (PID: {process.pid})...")
                try:
                    process.terminate()
                    process.wait(timeout=5)
                    print(f"✅ {name} server stopped")
                except subprocess.TimeoutExpired:
                    print(f"🔪 Force killing {name} server...")
                    process.kill()
                    process.wait()
                except Exception as e:
                    print(f"⚠️  Error stopping {name} server: {e}")

        self.processes.clear()
        print("All servers stopped.")

    def run(self):
        """Run the full ADBC test environment."""
        # Set up signal handlers
        signal.signal(signal.SIGINT, self.stop_servers)
        signal.signal(signal.SIGTERM, self.stop_servers)

        # Start servers
        if not self.start_servers():
            print("❌ Failed to start servers. Exiting.")
            sys.exit(1)

        # Print connection info
        self.print_connection_info()

        # Start output monitoring
        monitor_threads = self.monitor_output()

        # Keep servers running
        try:
            while self.running:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\nReceived interrupt signal...")
        finally:
            self.stop_servers()


def main():
    """Main function for ADBC integration testing."""
    print("=" * 60)
    print("🔬 ADBC Integration Test Environment")
    print("=" * 60)
    print()

    test = ADBCIntegrationTest()
    test.run()


if __name__ == "__main__":
    main()
