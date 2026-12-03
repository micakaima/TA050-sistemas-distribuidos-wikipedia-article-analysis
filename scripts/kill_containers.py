import argparse
import json
import subprocess
import sys, os
from concurrent.futures import ThreadPoolExecutor, as_completed
from update_docker_compose import flatten_dict

CONFIG_PATH="./scripts/configs/kill_containers.json"

def load_config(config_path):
    if not os.path.exists(config_path):
        raise FileNotFoundError("Config file not found")
    with open(config_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    return flatten_dict(data)

def load_containers(config):
    containers = config["kill"]
    return [str(name).strip() for name in containers if str(name).strip()]

def kill_one(container, signal):
    try:
        result = subprocess.run(
            ["docker", "kill", "--signal", signal, container],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode == 0:
            return container, True, result.stdout.strip() or "killed"
        return container, False, (result.stderr.strip() or result.stdout.strip() or f"exit code {result.returncode}")
    except Exception as exc:
        return container, False, str(exc)


def main():
    parser = argparse.ArgumentParser(description="Mata en simultaneo contenedores especificados")
    parser.add_argument("--config", default=CONFIG_PATH, help="Path del archivo de configuracion")
    parser.add_argument("--signal", default=None, help="Señal a enviar (por defecto: KILL)")
    args = parser.parse_args()

    try:
        config = load_config(args.config)
        containers = load_containers(config)
    except Exception as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        return 1

    signal = args.signal if args.signal is not None else config["signal"]
    print(f"Matando {len(containers)} contenedor(es) en simultaneo con señal {signal}...")

    failed = False
    with ThreadPoolExecutor(max_workers=len(containers)) as executor:
        futures = {executor.submit(kill_one, name, signal): name for name in containers}
        for future in as_completed(futures):
            name, ok, message = future.result()
            status = "OK" if ok else "ERROR"
            print(f"[{status}] {name}: {message}")
            if not ok:
                failed = True

    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
