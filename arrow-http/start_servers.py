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
import os
import argparse
from pathlib import Path


class ServerManager:
    """Manages HTTP and Flight SQL servers."""

    def __init__(self):
        self.processes = []
        self.project_root = Path(__file__).parent

    def start_http_server(self, port=8000, host="0.0.0.0"):
        """Start the HTTP server using uvicorn."""
        print(f"Starting HTTP server on {host}:{port}...")

        try:
            # Start uvicorn
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "uvicorn",
                    "http_server:app",
                    "--host",
                    host,
                    "--port",
                    str(port),
                ],
                cwd=self.project_root,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

            self.processes.append(("HTTP", process))
            print(f"HTTP server started (PID: {process.pid})")
            return True

        except Exception as e:
            print(f"Failed to start HTTP server: {e}")
            return False

    def start_flight_server(self, port=8815, host="grpc://0.0.0.0"):
        """Start the Flight SQL server."""
        print(f"Starting Flight SQL server on {host}:{port}...")

        try:
            # Start flight SQL server
            process = subprocess.Popen(
                [sys.executable, "flight_server.py"],
                cwd=self.project_root,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

            self.processes.append(("FlightSQL", process))
            print(f"Flight SQL server started (PID: {process.pid})")
            return True

        except Exception as e:
            print(f"Failed to start Flight SQL server: {e}")
            return False

    def wait_for_server(self, server_type, url, max_attempts=30, delay=1):
        """Wait for a server to become available."""
        import requests

        print(f"Waiting for {server_type} server to be ready...")

        for attempt in range(max_attempts):
            try:
                if server_type == "HTTP":
                    response = requests.get(url, timeout=2)
                    if response.status_code == 200:
                        print(f"{server_type} server is ready!")
                        return True
                elif server_type == "Flight":
                    # For Flight, we'll try a simple connection test
                    # This is a simplified check
                    print(f"Attempt {attempt + 1}/{max_attempts}...")

                time.sleep(delay)
            except Exception:
                pass

        print(f"Warning: {server_type} server may not be ready yet")
        return False

    def stop_all(self):
        """Stop all running servers."""
        print("\nStopping all servers...")

        for server_name, process in self.processes:
            if process.poll() is None:  # Still running
                print(f"Stopping {server_name} server (PID: {process.pid})...")
                try:
                    process.terminate()
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    print(f"Force killing {server_name} server...")
                    process.kill()
                    process.wait()

        self.processes.clear()
        print("All servers stopped.")

    def monitor_processes(self):
        """Monitor running processes and handle signals."""
        try:
            while True:
                # Check if any process has died
                for server_name, process in self.processes[:]:
                    if process.poll() is not None:
                        stdout, stderr = process.communicate()
                        print(f"\n{server_name} server has stopped!")
                        if stderr:
                            print(f"Error output: {stderr}")
                        self.processes.remove((server_name, process))

                # If no processes are running, exit
                if not self.processes:
                    print("All servers have stopped.")
                    break

                time.sleep(1)

        except KeyboardInterrupt:
            print("\nReceived interrupt signal...")
            self.stop_all()


def check_dependencies():
    """Check if required dependencies are available."""
    required_modules = ["pyarrow", "fastapi", "uvicorn"]
    missing = []

    for module in required_modules:
        try:
            __import__(module)
        except ImportError:
            missing.append(module)

    if missing:
        print("ERROR: Missing required dependencies:")
        for module in missing:
            print(f"  - {module}")
        print("\nPlease install them with:")
        print(f"  pip install {' '.join(missing)}")
        return False

    return True


def main():
    """Main function."""
    parser = argparse.ArgumentParser(
        description="Start HTTP and Flight SQL servers for Arrow data streaming"
    )
    parser.add_argument(
        "--http-only", action="store_true", help="Start only the HTTP server"
    )
    parser.add_argument(
        "--flight-only", action="store_true", help="Start only the Flight SQL server"
    )
    parser.add_argument(
        "--http-port", type=int, default=8000, help="HTTP server port (default: 8000)"
    )
    parser.add_argument(
        "--flight-port",
        type=int,
        default=8815,
        help="Flight SQL server port (default: 8815)",
    )
    parser.add_argument(
        "--wait",
        action="store_true",
        help="Wait for servers to be ready before exiting",
    )

    args = parser.parse_args()

    # Check dependencies
    if not check_dependencies():
        sys.exit(1)

    manager = ServerManager()

    # Handle graceful shutdown
    def signal_handler(signum, frame):
        print(f"\nReceived signal {signum}")
        manager.stop_all()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    print("Arrow HTTP & Flight SQL Server Startup")
    print("=" * 50)

    # Start servers based on arguments
    started_any = False

    if not args.http_only and not args.flight_only:
        # Start both servers
        print("Starting both HTTP and Flight SQL servers...")

        if manager.start_http_server(port=args.http_port):
            started_any = True
            time.sleep(2)  # Give HTTP server time to start

        if manager.start_flight_server(port=args.flight_port):
            started_any = True

    elif args.http_only:
        print("Starting HTTP server only...")
        if manager.start_http_server(port=args.http_port):
            started_any = True

    elif args.flight_only:
        print("Starting Flight SQL server only...")
        if manager.start_flight_server(port=args.flight_port):
            started_any = True

    if not started_any:
        print("Failed to start any servers. Exiting.")
        sys.exit(1)

    print("\n" + "=" * 50)
    print("Servers started successfully!")
    print("=" * 50)
    print(f"HTTP server:   http://localhost:{args.http_port}/")
    print(f"Flight server: grpc://localhost:{args.flight_port}/")
    print("\nTo test the servers, run:")
    print(f"  python client_test.py")
    print("\nPress Ctrl+C to stop all servers")
    print("=" * 50)

    # Wait for servers to be ready if requested
    if args.wait:
        manager.wait_for_server("HTTP", f"http://localhost:{args.http_port}/")
        time.sleep(2)  # Extra time for Flight server

    # Monitor processes
    manager.monitor_processes()


if __name__ == "__main__":
    main()
