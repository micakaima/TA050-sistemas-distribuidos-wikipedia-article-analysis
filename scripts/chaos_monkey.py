import argparse
import json
import subprocess
import time, os
import random
from update_docker_compose import flatten_dict
from kill_containers import kill_one

CONFIG_PATH="./scripts/configs/chaos_monkey_config.json"

def load_config(config_path=CONFIG_PATH):
    if not os.path.exists(config_path):
        raise FileNotFoundError("Config file not found")
    with open(config_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    return flatten_dict(data)

def load_excepted_containers(config):
    containers = config["exclude"]
    return [str(name).strip() for name in containers if str(name).strip()]

def extract_compose_containers(excepted_containers):
    try:
        result = subprocess.run(
            ['docker', 'compose', 'ps', '--format', '{{.Names}}'],
            capture_output=True,
            text=True,
            check=True
        )
        compose_containers = [name.strip() for name in result.stdout.strip().split('\n') if name.strip()]
        kill_containers = []
        for c in compose_containers:
            for excepted in excepted_containers:
                if not c.startswith(excepted):
                    kill_containers.append(c)
        return kill_containers
    except Exception as e:
        print(f"[ERROR] {e}")
        return []

def main():
    config = load_config()
    parser = argparse.ArgumentParser(description="Chaos Monkey: Mata nodos aleatorios cada X segundos (configurable)")
    parser.add_argument("--signal", default=config["signal"], help="Señal a enviar (por defecto: KILL)")
    parser.add_argument("--interval", type=float, default=config["kill_interval_sec"], help="Intervalo entre kills")
    args = parser.parse_args()

    try:
        excepted_containers = load_excepted_containers(config)
        kill_containers = extract_compose_containers(excepted_containers)
    except:
        return 1

    if not kill_containers:
        print("[ERROR] No containers to be killed")
        return 0

    print("[CHAOS MONKEY] Starting to Kill... (Ctrl+C to Stop)")
    try:
        while True:
            target = random.choice(kill_containers)
            name, ok, msg = kill_one(target, args.signal)
            if ok:
                print(f"[CHAOS MONKEY] Killed Container: {name}")
                time.sleep(args.interval)
            else:
                print(f"[CHAOS MONKEY] Failed to Kill: {name} - {msg}")
    except KeyboardInterrupt:
        print("[CHAOS MONKEY] Stopping the Kill... (for now)")
        return 0

if __name__ == "__main__":
    raise SystemExit(main())
