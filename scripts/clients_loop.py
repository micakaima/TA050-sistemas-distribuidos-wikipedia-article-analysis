import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime

from update_docker_compose import flatten_dict

CONFIG_PATH = "./scripts/configs/clients_loop_config.json"
QUERIES = range(1, 6)


# Mantiene clientes conectándose al sistema durante un tiempo: cada vez que un
# contenedor client_N termina (bien o porque lo mataron) lo vuelve a levantar,
# así que cada corrida entra como un cliente nuevo. Guarda la salida de cada
# corrida exitosa y al final la valida contra <reference_dir>/results_N.
# Las caídas se provocan aparte (docker kill, chaos_monkey.py).
def load_config(config_path):
    if not os.path.exists(config_path):
        raise FileNotFoundError("Config file not found")
    with open(config_path, "r", encoding="utf-8") as f:
        return flatten_dict(json.load(f))


def parse_arguments(config):
    parser = argparse.ArgumentParser(description="Relanza clientes continuamente y valida cada corrida")
    parser.add_argument("--config", default=CONFIG_PATH, help="Path del archivo de configuración")
    parser.add_argument("--compose-file", default=config["compose_file"], help="Archivo docker compose a usar")
    parser.add_argument("--duration", type=float, default=config["duration_sec"], help="Segundos durante los que se relanzan clientes")
    parser.add_argument("--clients", nargs="*", default=config["clients"], help="Contenedores a relanzar (vacío: todos los client_N)")
    parser.add_argument("--reference-dir", default=config["reference_dir"], help="Directorio con results_N/ de una corrida sin fallas")
    parser.add_argument("--runs-dir", default=config["runs_dir"], help="Dónde guardar la salida de cada corrida")
    parser.add_argument("--drain-timeout", type=float, default=config["drain_timeout_sec"], help="Segundos máximos esperando a los clientes en curso al terminar")
    parser.add_argument("--poll-interval", type=float, default=config["poll_interval_sec"], help="Segundos entre chequeos")
    return parser.parse_args()


def log(msg):
    print(f"[CLIENTS LOOP {datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def docker(*args):
    return subprocess.run(["docker", *args], capture_output=True, text=True)


def discover_clients(compose_file):
    result = docker("compose", "-f", compose_file, "ps", "-a", "--format", "{{.Names}}")
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip())
    names = [n.strip() for n in result.stdout.split("\n") if n.strip().startswith("client_")]
    return sorted(names, key=client_index)


def client_index(name):
    return int(name.rsplit("_", 1)[1])


# Devuelve (running, exit_code, started_at); started_at identifica cada corrida.
def inspect(name):
    result = docker("inspect", "-f", "{{.State.Running}} {{.State.ExitCode}} {{.State.StartedAt}}", name)
    if result.returncode != 0:
        return None
    running, exit_code, started_at = result.stdout.split()
    return running == "true", int(exit_code), started_at


class Loop:
    def __init__(self, args, clients):
        self.args = args
        self.clients = clients
        self.session_dir = os.path.join(args.runs_dir, datetime.now().strftime("%Y%m%d_%H%M%S"))
        self.started = {}  # contenedor -> started_at de la corrida en curso
        self.run_count = {name: 0 for name in clients}
        self.runs = []  # (contenedor, n, estado, path de la salida)

    def start(self, name):
        result = docker("start", name)
        if result.returncode != 0:
            log(f"No se pudo iniciar {name}: {result.stderr.strip()}")
            return
        state = inspect(name)
        if state:
            self.started[name] = state[2]
            self.run_count[name] += 1
            log(f"{name}: corrida {self.run_count[name]} iniciada")

    # Registra el fin de la corrida en curso de un contenedor.
    def record(self, name, status):
        n = self.run_count[name]
        output = None
        if status == "ok":
            output = os.path.join(self.session_dir, f"{name}_run_{n}")
            shutil.copytree(f"data/output/output_{client_index(name)}", output)
        self.runs.append((name, n, status, output))
        log(f"{name}: corrida {n} {'terminó OK' if status == 'ok' else status}")
        self.started.pop(name, None)

    # Revisa un contenedor; devuelve True si está corriendo una corrida propia.
    def poll(self, name, relaunch):
        state = inspect(name)
        if state is None:
            return False
        running, exit_code, started_at = state
        tracked = self.started.get(name)
        if tracked is not None and started_at != tracked:
            # Alguien lo reinició a mano entre dos chequeos.
            self.record(name, "interrumpida (reiniciada por fuera del script)")
            if running:
                self.started[name] = started_at
                self.run_count[name] += 1
                log(f"{name}: corrida {self.run_count[name]} iniciada por fuera del script")
                return True
        if running:
            if tracked is None:
                self.started[name] = started_at
                self.run_count[name] += 1
                log(f"{name}: corrida {self.run_count[name]} en curso")
            return True
        if name in self.started:
            self.record(name, "ok" if exit_code == 0 else f"caída (exit {exit_code})")
        if relaunch:
            self.start(name)
            return True
        return False

    def run(self):
        os.makedirs(self.session_dir, exist_ok=True)
        log(f"Relanzando {', '.join(self.clients)} durante {self.args.duration:.0f}s (Ctrl+C para cortar antes)")
        deadline = time.monotonic() + self.args.duration
        try:
            while time.monotonic() < deadline:
                for name in self.clients:
                    self.poll(name, relaunch=True)
                time.sleep(self.args.poll_interval)
        except KeyboardInterrupt:
            log("Interrumpido: no se lanzan más clientes")

        log("Tiempo cumplido: esperando a los clientes en curso")
        drain_deadline = time.monotonic() + self.args.drain_timeout
        pending = list(self.clients)
        while pending and time.monotonic() < drain_deadline:
            pending = [name for name in pending if self.poll(name, relaunch=False)]
            if pending:
                time.sleep(self.args.poll_interval)
        for name in pending:
            log(f"{name}: sigue corriendo tras {self.args.drain_timeout:.0f}s, no se valida")


def compare(query, produced, expected):
    script = "scripts/compare_q2_deterministic.py" if query == 2 else "scripts/compare_specific_outputs.py"
    result = subprocess.run([sys.executable, script, "-f1", produced, "-f2", expected], capture_output=True, text=True)
    return result.returncode == 0


def validate(runs, reference_dir):
    print()
    print("=== Resumen ===")
    all_ok = True
    for name, n, status, output in runs:
        if output is None:
            print(f"{name} corrida {n}: {status}")
            continue
        reference = os.path.join(reference_dir, f"results_{client_index(name)}")
        failed = [q for q in QUERIES if not compare(q,
                                                   os.path.join(output, f"query_{q}_result.txt"),
                                                   os.path.join(reference, f"query_{q}_result.txt"))]
        if failed:
            all_ok = False
            print(f"{name} corrida {n}: DIFIERE en {', '.join(f'q{q}' for q in failed)} ({output} vs {reference})")
        else:
            print(f"{name} corrida {n}: OK")
    ok_runs = sum(1 for run in runs if run[2] == "ok")
    print(f"Corridas: {len(runs)} | terminadas: {ok_runs} | caídas o interrumpidas: {len(runs) - ok_runs}")
    return all_ok


def main():
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--config", default=CONFIG_PATH)
    known, _ = parser.parse_known_args()
    try:
        config = load_config(known.config)
    except FileNotFoundError as e:
        print(f"[ERROR] {e}")
        return 1
    args = parse_arguments(config)

    try:
        clients = args.clients or discover_clients(args.compose_file)
    except RuntimeError as e:
        print(f"[ERROR] {e}")
        return 1
    if not clients:
        print("[ERROR] No hay contenedores client_N (¿está levantado el sistema?)")
        return 1

    loop = Loop(args, clients)
    loop.run()
    return 0 if validate(loop.runs, args.reference_dir) else 1


if __name__ == "__main__":
    raise SystemExit(main())
