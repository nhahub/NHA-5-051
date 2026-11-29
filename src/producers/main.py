import subprocess
import sys
import time


def main():
    processes = {}

    producer_modules = [
        "src.producers.static_producer",
        "src.producers.dynamic_producer",
    ]

    try:
        for module in producer_modules:
            print(f"Starting {module}...")

            processes[module] = subprocess.Popen(
                [sys.executable, "-m", module]
            )

            time.sleep(2)

        print("\nAll producers started successfully.")
        print("Press Ctrl+C to stop all producers.\n")

        while True:
            for module, process in processes.items():
                exit_code = process.poll()

                if exit_code is not None:
                    raise RuntimeError(
                        f"{module} stopped unexpectedly "
                        f"with exit code {exit_code}"
                    )

            time.sleep(2)

    except KeyboardInterrupt:
        print("\nStopping all producers...")

    except Exception as error:
        print(f"\nError: {error}")

    finally:
        for process in processes.values():
            if process.poll() is None:
                process.terminate()

        for process in processes.values():
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

        print("All producers stopped.")


if __name__ == "__main__":
    main()