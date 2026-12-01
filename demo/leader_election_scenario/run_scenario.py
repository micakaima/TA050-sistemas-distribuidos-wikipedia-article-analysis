import sys
import subprocess
import time
import os

COMPOSE_FILE="demo/leader_election_scenario/docker-compose.yaml"
CHAOS_CONFIG="demo/leader_election_scenario/chaos_monkey_config.json"
UPDATE_CONFIG="demo/leader_election_scenario/docker_compose_config.json"
CHAOS_SCRIPT="scripts/chaos_monkey.py"
UPDATE_SCRIPT="scripts/update_docker_compose.py"
INITIAL_WAIT=15

def main():
    chaos_cmd = [sys.executable, CHAOS_SCRIPT, "--config", CHAOS_CONFIG, "--compose-file", COMPOSE_FILE]
    update_cmd = [sys.executable, UPDATE_SCRIPT, "--config", UPDATE_CONFIG]

    logs_proc = None
    try:
        logs_proc = run_scenario(chaos_cmd, update_cmd)
    except KeyboardInterrupt:
        print("[SCENARIO] Exiting Scenario...")
        return 0
    finally:
        print("[SCENARIO] Running docker compose down...")
        subprocess.run(["docker", "compose", "-f", COMPOSE_FILE, "down"], check=False)
        if logs_proc is not None:
            logs_proc.terminate()
        clean_state_dir()


def run_scenario(chaos_cmd, update_cmd):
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

    logs_proc = subprocess.Popen(
        ["docker", "compose", "-f", COMPOSE_FILE, "logs", "-f"],
    )

    print(f"[SCENARIO] Waiting {INITIAL_WAIT}s to let containers start")
    time.sleep(INITIAL_WAIT)

    print("[SCENARIO] Starting Chaos Monkey...")
    try:
        _ = subprocess.run(chaos_cmd, check=False)
        return logs_proc
    except KeyboardInterrupt:
        print("[SCENARIO] Exiting Scenario...")
        return logs_proc


def run_scenario_without_chaos(update_cmd):
    compose_cmd = ["docker", "compose", "-f", COMPOSE_FILE, "up", "--build"]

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