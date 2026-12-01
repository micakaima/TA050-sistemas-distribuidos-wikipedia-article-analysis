import sys
import subprocess
import time
import os

COMPOSE_FILE="demo/catastrophy_scenario/docker-compose.yaml"
UPDATE_CONFIG="demo/catastrophy_scenario/docker_compose_config.json"
KILL_ALL_SCRIPT="scripts/kill_containers.py"
KILL_ALL_CONFIG="demo/catastrophy_scenario/kill_containers_config.json"
UPDATE_SCRIPT="scripts/update_docker_compose.py"
INITIAL_WAIT=20

def main():
    kill_all_cmd = [sys.executable, KILL_ALL_SCRIPT, "--config", KILL_ALL_CONFIG]
    update_cmd = [sys.executable, UPDATE_SCRIPT, "--config", UPDATE_CONFIG]

    logs_proc = None
    try:
        logs_proc = run_scenario(kill_all_cmd, update_cmd)
    except KeyboardInterrupt:
        print("[SCENARIO] Exiting Scenario...")
        return 0
    finally:
        print("[SCENARIO] Running docker compose down...")
        subprocess.run(["docker", "compose", "-f", COMPOSE_FILE, "down"], check=False)
        if logs_proc is not None:
            logs_proc.terminate()
        clean_state_dir()


def run_scenario(kill_all_cmd, update_cmd):
    compose_cmd = ["docker", "compose", "-f", COMPOSE_FILE, "up", "-d", "--build"]

    print("[SCENARIO] Updating docker-compose...")
    update_res = subprocess.run(update_cmd, check=False)
    if update_res.returncode != 0:
        print(f"[ERROR] While updating docker compose (exit code {update_res.returncode})")
        return None

    print("[SCENARIO] Lifting Containers...")
    try:
        res = subprocess.run(compose_cmd, check=False)
        if res.returncode != 0:
            print(f"[ERROR] While lifting containers (exit code {res.returncode})")
            return None

        logs_proc = subprocess.Popen(
            ["docker", "compose", "-f", COMPOSE_FILE, "logs", "-f"],
        )
        time.sleep(INITIAL_WAIT)

        print("[SCENARIO] Killing All containers...")
        kill_res = subprocess.run(kill_all_cmd, check=False)
        if kill_res.returncode != 0:
            print(f"[ERROR] While killing containers (exit code {kill_res.returncode})")

        print("[SCENARIO] Containers killed. The system will stay up until you press Ctrl+C.")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("[SCENARIO] Exiting Scenario...")
            return logs_proc
    except KeyboardInterrupt:
        print("[SCENARIO] Exiting Scenario...")
        return logs_proc


def clean_state_dir():
    state_dir = os.path.join(os.getcwd(), "data", "state")
    print("[SCENARIO] Cleaning data/state...")
    res = subprocess.run(["docker", "run", "--rm", "-v", f"{state_dir}:/state", "busybox", "sh","-c", "rm -rf /state/*"], check=False)
    if res.returncode != 0:
        print(f"[SCENARIO] Failed to clean data/state (exit code {res.returncode})")


if __name__ == "__main__":
    raise SystemExit(main())