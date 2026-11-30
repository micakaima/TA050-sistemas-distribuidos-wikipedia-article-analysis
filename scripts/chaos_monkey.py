import argparse
import json
import subprocess
import time, os
import random
from update_docker_compose import flatten_dict
from kill_containers import kill_one
from datetime import datetime

CONFIG_PATH="./scripts/configs/chaos_monkey_config.json"

def load_config(config_path):
    if not os.path.exists(config_path):
        raise FileNotFoundError("Config file not found")
    with open(config_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    return flatten_dict(data)

def load_excepted_containers(config):
    containers = config["exclude"]
    return [str(name).strip() for name in containers if str(name).strip()]

def extract_compose_containers(compose_file, excepted_containers):
    try:
        result = subprocess.run(
            ['docker', 'compose', '-f', compose_file, 'ps', '--format', '{{.Names}}'],
            capture_output=True,
            text=True,
            check=True
        )
        compose_containers = [name.strip() for name in result.stdout.strip().split('\n') if name.strip()]
        kill_containers = []
        for c in compose_containers:
            if not any(c.startswith(excepted) for excepted in excepted_containers):
                kill_containers.append(c)
        return kill_containers
    except Exception as e:
        print(f"[ERROR] {e}")
        return []

def main():
    parser = argparse.ArgumentParser(description="Chaos Monkey: Mata nodos aleatorios cada X segundos (configurable)")
    parser.add_argument("--config", default=CONFIG_PATH, help="Path del archivo de configuracion")
    parser.add_argument("--compose-file", default="docker-compose.yaml", help="Archivo docker compose a usar")
    parser.add_argument("--signal", default=None, help="Señal a enviar (por defecto: KILL)")
    parser.add_argument("--interval", type=float, default=None, help="Intervalo entre kills")
    args = parser.parse_args()

    try:
        config = load_config(args.config)
        excepted_containers = load_excepted_containers(config)
        kill_containers = extract_compose_containers(args.compose_file, excepted_containers)
    except:
        return 1

    signal = args.signal if args.signal is not None else config["signal"]
    interval = args.interval if args.interval is not None else config["kill_interval_sec"]

    if not kill_containers:
        print("[ERROR] No containers to be killed")
        return 0

    print("[CHAOS MONKEY] Starting to Kill... (Ctrl+C to Stop)")
    try:
        while True:
            kill_containers = extract_compose_containers(args.compose_file, excepted_containers)
            if not kill_containers:
                print("[CHAOS MONKEY] No running containers to kill; retrying...")
                time.sleep(interval)
                continue

            target = random.choice(kill_containers)
            name, ok, msg = kill_one(target, signal)
            if ok:
                print(f"[CHAOS MONKEY] {datetime.now()} Killed Container: {name}")
            else:
                print(f"[CHAOS MONKEY] {datetime.now()} Failed to Kill: {name} - {msg}")
            time.sleep(interval)
    except KeyboardInterrupt:
        print("[CHAOS MONKEY] Stopping the Kill... (for now)")
        return 0

if __name__ == "__main__":
    raise SystemExit(main())
