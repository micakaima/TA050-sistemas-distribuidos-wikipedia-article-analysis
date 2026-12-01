import sys
import subprocess
import os

COMPOSE_FILE="demo/duplication_scenario/docker-compose.yaml"
UPDATE_CONFIG="demo/duplication_scenario/docker_compose_config.json"
UPDATE_SCRIPT="scripts/update_docker_compose.py"

def main():
    update_cmd = [sys.executable, UPDATE_SCRIPT, "--config", UPDATE_CONFIG]

    logs_proc = None
    try:
        logs_proc = run_scenario(update_cmd)
        if logs_proc is not None:
            logs_proc.wait()
    except KeyboardInterrupt:
        print("[SCENARIO] Exiting Scenario...")
        return 0
    finally:
        print("[SCENARIO] Running docker compose down...")
        subprocess.run(["docker", "compose", "-f", COMPOSE_FILE, "down"], check=False)
        if logs_proc is not None:
            logs_proc.terminate()
        clean_state_dir()


def run_scenario(update_cmd):
    compose_cmd = ["docker", "compose", "-f", COMPOSE_FILE, "up", "-d", "--build"]

    print("[SCENARIO] Updating docker-compose...")
    update_res = subprocess.run(update_cmd, check=False)
    if update_res.returncode != 0:
        print(f"[ERROR] While updating docker compose (exit code {update_res.returncode})")
        return None

    print("[SCENARIO] Lifting Containers...")
    res = subprocess.run(compose_cmd, check=False)
    if res.returncode != 0:
        print(f"[ERROR] While lifting containers (exit code {res.returncode})")
        return None

    return subprocess.Popen(
        ["docker", "compose", "-f", COMPOSE_FILE, "logs", "-f"],
    )


def clean_state_dir():
    state_dir = os.path.join(os.getcwd(), "data", "state")
    print("[SCENARIO] Cleaning data/state...")
    res = subprocess.run(["docker", "run", "--rm", "-v", f"{state_dir}:/state", "busybox", "sh","-c", "rm -rf /state/*"], check=False)
    if res.returncode != 0:
        print(f"[SCENARIO] Failed to clean data/state (exit code {res.returncode})")


if __name__ == "__main__":
    raise SystemExit(main())
