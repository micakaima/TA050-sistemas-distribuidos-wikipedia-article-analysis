import argparse
import json
import subprocess
import time, os
import random
import signal
import threading
from datetime import datetime
from update_docker_compose import flatten_dict
from kill_containers import kill_one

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

# Un contenedor queda excluido por nombre exacto ("health_checker_0") o por prefijo de
# réplicas ("client" excluye client_0, client_1, ...).
def is_excluded(container, excepted_containers):
    return any(container == e or container.startswith(f"{e}_") for e in excepted_containers)

def log(msg):
    print(f"[CHAOS MONKEY {datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)

def extract_compose_containers(compose_file, excepted_containers):
    try:
        result = subprocess.run(
            ['docker', 'compose', '-f', compose_file, 'ps', '--format', '{{.Names}}'],
            capture_output=True,
            text=True,
            check=True
        )
        compose_containers = [name.strip() for name in result.stdout.strip().split('\n') if name.strip()]
        return [c for c in compose_containers if not is_excluded(c, excepted_containers)]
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

    kill_signal = args.signal if args.signal is not None else config["signal"]
    interval = args.interval if args.interval is not None else config["kill_interval_sec"]

    if not kill_containers:
        print("[ERROR] No containers to be killed")
        return 0

    # SIGINT/SIGTERM solo levantan la bandera: así un kill en curso siempre queda registrado.
    stop = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())

    log("Starting to Kill... (Ctrl+C to Stop)")
    while not stop.is_set():
        kill_containers = extract_compose_containers(args.compose_file, excepted_containers)
        if not kill_containers:
            log("No running containers to kill; retrying...")
            stop.wait(interval)
            continue

        target = random.choice(kill_containers)
        # Se avisa antes de matar: `docker kill` puede tardar segundos en retornar.
        log(f"Killing Container: {target}")
        name, ok, msg = kill_one(target, kill_signal)
        if ok:
            log(f"Killed Container: {name}")
        else:
            log(f"Failed to Kill: {name} - {msg}")
        stop.wait(interval)

    log("Stopping the Kill... (for now)")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
