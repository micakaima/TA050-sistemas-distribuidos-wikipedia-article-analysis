#!/usr/bin/env python3
"""Escenario "Bajas al azar": mata nodos al azar mientras entran clientes y valida solo.

Uso (desde cualquier directorio):
    python3 demo/random_kills_scenario/automated/run_scenario.py

Fases:
  1. Preparación: regenera el compose del escenario, limpia estado y salidas, levanta todo y
     espera a que los health checkers elijan líder.
  2. Referencia: la primera corrida de los clientes, sin fallas, se guarda como referencia
     (o se usa --reference-dir).
  3. Chaos: scripts/chaos_monkey.py mata nodos mientras scripts/clients_loop.py relanza clientes.
  4. Verificación: resultados iguales a la referencia, cada nodo matado revivido, sin estado de
     clientes en data/state, colas de RabbitMQ en 0 y bajas ocurridas con clientes procesando.
  5. Informe (data/output/scenario_runs/<fecha>/report.md) y teardown.

Código de salida: 0 pasó, 1 falló alguna verificación, 2 error de preparación, 130 interrumpido.
Docker solo lo usa este script de prueba para provocar fallas e inspeccionar el resultado; el
sistema bajo prueba detecta las caídas por su cuenta (heartbeats UDP).
"""

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
CONFIG_PATH = os.path.join(REPO_ROOT, "demo", "random_kills_scenario", "automated", "scenario_config.json")
QUERIES = range(1, 6)

KILL_ATTEMPT_RE = re.compile(r"Killing Container: (\S+)")
KILL_RE = re.compile(r"Killed Container: (\S+)")
RESTART_RE = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z).*?Restarting node (\S+)")
RUN_STARTED_RE = re.compile(r"\] (client_\d+): corrida \d+ (?:iniciada|en curso)")
RUN_ENDED_RE = re.compile(r"\] (client_\d+): corrida \d+ (?:terminó|caída|interrumpida)")
STUCK_RE = re.compile(r"\] (client_\d+): sigue corriendo")
SUMMARY_OK_RE = re.compile(r"^(client_\d+ corrida \d+): OK$")
SUMMARY_DIFF_RE = re.compile(r"^(client_\d+ corrida \d+): (DIFIERE en [^(]*)")
SUMMARY_CRASH_RE = re.compile(r"^(client_\d+ corrida \d+): ((?:caída|interrumpida).*)$")
SUMMARY_TOTALS_RE = re.compile(r"^Corridas: \d+ \| terminadas: \d+")

# Líneas de los contenedores que se muestran en vivo, por tipo de contenedor.
LIVE_LOGS = {
    "health_checker": ("HC", re.compile(
        r"Detected Unresponsive Node|Restarting node|Detected Leader Dead|Starting Election"
        r"|New leader|Entered heartbeat sending loop")),
    "gateway": ("GW", re.compile(
        r"Client lost before finishing|Client left open by a previous gateway run|Abort published")),
    "client": ("CLIENTES", re.compile(r"Session lost|Restarting from scratch")),
}


class ScenarioError(Exception):
    """Error de preparación: el escenario no llegó a probar nada."""


def parse_docker_ts(raw):
    """'2026-11-30T19:21:29.933888000Z' -> epoch (docker imprime nanosegundos)."""
    base, _, fraction = raw.rstrip("Z").partition(".")
    parsed = datetime.strptime(base, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    return parsed.timestamp() + float(f"0.{fraction or 0}")


def docker_ts(epoch):
    seconds = datetime.fromtimestamp(epoch, timezone.utc)
    return seconds.strftime("%Y-%m-%dT%H:%M:%S.") + f"{seconds.microsecond:06d}000Z"


def parse_kill_attempt(line):
    match = KILL_ATTEMPT_RE.search(line)
    return match.group(1) if match else None


def parse_kill(line):
    match = KILL_RE.search(line)
    return match.group(1) if match else None


def parse_restarts(log_text):
    """[(nodo, epoch)] a partir de logs con timestamps de docker de los health checkers."""
    return [(node, parse_docker_ts(ts)) for ts, node in RESTART_RE.findall(log_text)]


def match_revivals(kills, restarts, tolerance=1.0):
    """Empareja cada baja (nodo, t) con el primer reinicio posterior del mismo nodo.

    Cada reinicio revive a lo sumo una baja. Devuelve [(nodo, t_baja, t_reinicio o None)].
    """
    available = sorted(restarts, key=lambda r: r[1])
    matched = []
    for node, killed_at in sorted(kills, key=lambda k: k[1]):
        found = next((i for i, (n, t) in enumerate(available)
                      if n == node and t >= killed_at - tolerance), None)
        matched.append((node, killed_at, None if found is None else available.pop(found)[1]))
    return matched


def parse_loop_output(lines):
    """Interpreta la salida de scripts/clients_loop.py."""
    result = {"ok": [], "differ": [], "crashed": [], "stuck": [], "complete": False}
    for line in lines:
        line = line.rstrip()
        if match := SUMMARY_OK_RE.match(line):
            result["ok"].append(match.group(1))
        elif match := SUMMARY_DIFF_RE.match(line):
            result["differ"].append(f"{match.group(1)}: {match.group(2).strip()}")
        elif match := SUMMARY_CRASH_RE.match(line):
            result["crashed"].append(f"{match.group(1)}: {match.group(2)}")
        elif match := STUCK_RE.search(line):
            result["stuck"].append(match.group(1))
        elif SUMMARY_TOTALS_RE.match(line):
            result["complete"] = True
    return result


def find_failures(matched, down_nodes, clients, residual, queues, kills_while_busy, min_kills, errors=()):
    """Devuelve los motivos de falla; una lista vacía significa que el escenario pasó."""
    failures = list(errors)
    if not clients["complete"]:
        failures.append("clients_loop no llegó a imprimir su resumen")
    if clients["differ"]:
        failures.append(f"corridas que difieren de la referencia: {'; '.join(clients['differ'])}")
    if clients["crashed"]:
        failures.append(f"corridas de clientes caídas o interrumpidas: {'; '.join(clients['crashed'])}")
    if clients["stuck"]:
        failures.append(f"clientes colgados sin terminar: {', '.join(clients['stuck'])}")
    if not clients["ok"] and not clients["differ"]:
        failures.append("ninguna corrida de cliente llegó a validarse")
    unrevived = sorted({node for node, _, restarted_at in matched if restarted_at is None})
    if unrevived:
        failures.append(f"nodos sin revivir: {', '.join(unrevived)}")
    if down_nodes:
        failures.append(f"contenedores caídos al final: {', '.join(down_nodes)}")
    if residual:
        failures.append(f"estado residual de clientes: {', '.join(residual)}")
    if queues is None:
        failures.append("no se pudieron consultar las colas de RabbitMQ")
    elif queues:
        failures.append("colas con mensajes: " + ", ".join(f"{n}={m}" for n, m in sorted(queues.items())))
    if len(matched) < min_kills:
        failures.append(f"solo hubo {len(matched)} bajas (mínimo {min_kills})")
    if kills_while_busy == 0:
        failures.append("ninguna baja ocurrió con clientes procesando")
    return failures


def residual_client_state(state_dir):
    """Directorios client_* que quedaron en <state_dir>/<nodo>/."""
    residual = []
    if not os.path.isdir(state_dir):
        return residual
    for node in sorted(os.listdir(state_dir)):
        node_dir = os.path.join(state_dir, node)
        if os.path.isdir(node_dir):
            # os.listdir falla si no hay permisos, en lugar de aparentar que está limpio.
            residual += [f"{node}/{n}" for n in sorted(os.listdir(node_dir)) if n.startswith("client_")]
    return residual


# ---------------------------------------------------------------- consola y procesos

def clock(epoch=None):
    return datetime.fromtimestamp(epoch or time.time()).strftime("%H:%M:%S")


class Console:
    def __init__(self):
        self.lock = threading.Lock()
        self.file = None

    def say(self, tag, message, at=None):
        line = f"{clock(at)} [{tag}] {message}"
        with self.lock:
            print(line, flush=True)
            if self.file:
                print(line, file=self.file, flush=True)


console = Console()


def run(cmd, check=True, capture=True):
    result = subprocess.run(cmd, capture_output=capture, text=True, errors="replace")
    if check and result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()[-2000:]
        raise ScenarioError(f"falló `{' '.join(cmd)}`: {detail}")
    return result


def spawn(cmd, on_line):
    """Lanza un proceso en su propia sesión (el Ctrl+C lo maneja el orquestador) y lee su salida."""
    process = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                               errors="replace", bufsize=1, start_new_session=True)

    def pump():
        for line in process.stdout:
            on_line(line.rstrip("\n"))

    reader = threading.Thread(target=pump, daemon=True)
    reader.start()
    return process, reader


def stop_process(process, timeout=30):
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


class LogFollower:
    """Sigue los logs de un contenedor y vuelve a engancharse cada vez que muere y revive."""

    def __init__(self, container, tag, pattern, since):
        self.container, self.tag, self.pattern = container, tag, pattern
        self.last = docker_ts(since)
        self.stopped = threading.Event()
        self.process = None
        self.thread = threading.Thread(target=self.follow, daemon=True)
        self.thread.start()

    def follow(self):
        while not self.stopped.is_set():
            self.process = subprocess.Popen(
                ["docker", "logs", "-f", "-t", "--since", self.last, self.container],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace",
                start_new_session=True)
            if self.stopped.is_set():
                self.process.terminate()
            for line in self.process.stdout:
                self.show(line.rstrip("\n"))
            self.process.wait()
            self.stopped.wait(0.5)

    def show(self, line):
        raw, _, message = line.partition(" ")
        if not raw.endswith("Z") or raw <= self.last:
            return
        self.last = raw
        if self.pattern.search(message):
            message = re.sub(r"^\d{4}/\d\d/\d\d \d\d:\d\d:\d\d (INFO )?", "", message)
            console.say(self.tag, f"{self.container}: {message}", parse_docker_ts(raw))

    def stop(self):
        self.stopped.set()
        stop_process(self.process, timeout=5)
        self.thread.join(5)


class Scenario:
    def __init__(self, args):
        self.args = args
        self.compose = ["docker", "compose", "-f", args.compose_file]
        self.run_dir = os.path.join(REPO_ROOT, args.runs_dir, datetime.now().strftime("%Y%m%d_%H%M%S"))
        self.services = []
        self.stack_started = False
        self.chaos = self.loop = None
        self.followers = []
        self.lock = threading.Lock()
        self.kills = []  # (nodo, epoch, había clientes procesando)
        self.active_runs = set()
        self.pending_kill = None  # (nodo, epoch, ocupado) de la baja en curso
        self.loop_lines = []
        self.errors = []
        self.early_restarts = []

    def named(self, prefix):
        return [s for s in self.services if s.startswith(prefix + "_")]

    # Fase 1
    def prepare(self):
        console.say("ESCENARIO", "Fase 1/5: preparación")
        run([sys.executable, "scripts/update_docker_compose.py", "--config", self.args.compose_config,
             "--output", self.args.compose_file])
        self.services = run(self.compose + ["config", "--services"]).stdout.split()
        self.check_conflicts()
        self.stack_started = True
        self.down()
        self.clean_data()
        console.say("ESCENARIO", "Levantando el sistema (docker compose up --build)...")
        # Sin redirigir la salida: docker muestra el progreso del build y del arranque.
        if subprocess.run(self.compose + ["up", "-d", "--build"]).returncode != 0:
            raise ScenarioError("falló docker compose up; ver la salida de arriba")
        self.wait_for_leader()

    def check_conflicts(self):
        project = json.loads(run(self.compose + ["config", "--format", "json"]).stdout)["name"]
        listing = run(["docker", "ps", "-a", "--format", '{{.Names}}\t{{.Label "com.docker.compose.project"}}'])
        conflicts = [name for name, owner in (line.split("\t") for line in listing.stdout.splitlines())
                     if name in self.services and owner != project]
        if conflicts:
            raise ScenarioError(
                f"hay contenedores de otro despliegue con los mismos nombres ({', '.join(conflicts[:5])}...). "
                "Bajalo primero: docker compose -f docker-compose.yaml down -v --remove-orphans")

    def clean_data(self):
        script = ('rm -rf /state/*; for d in /out/output_[0-9]*; do '
                  'if [ -d "$d" ]; then rm -rf "$d"; fi; done')
        for directory in ("data/state", "data/output"):
            os.makedirs(directory, exist_ok=True)
        run(["docker", "run", "--rm", "-v", f"{REPO_ROOT}/data/state:/state",
             "-v", f"{REPO_ROOT}/data/output:/out", "busybox", "sh", "-c", script])

    def wait_for_leader(self):
        console.say("ESCENARIO", "Esperando a que los health checkers elijan líder...")
        deadline = time.time() + self.args.cluster_ready_timeout_sec
        while time.time() < deadline:
            for checker in self.named("health_checker"):
                logs = run(["docker", "logs", checker], check=False)
                if "Entered heartbeat sending loop" in logs.stdout + logs.stderr:
                    console.say("HC", f"{checker} es el líder")
                    return
            time.sleep(1)
        raise ScenarioError("no se eligió líder a tiempo")

    # Fase 2
    def build_reference(self):
        console.say("ESCENARIO", "Fase 2/5: corrida de referencia sin fallas")
        clients = self.named("client")
        deadline = time.time() + self.args.reference_timeout_sec
        while any(self.is_running(c) for c in clients):
            if time.time() > deadline:
                raise ScenarioError("los clientes no terminaron la corrida sin fallas")
            time.sleep(1)
        for client in clients:
            code = run(["docker", "inspect", "-f", "{{.State.ExitCode}}", client]).stdout.strip()
            if code != "0":
                raise ScenarioError(f"el sistema no funciona sin fallas: {client} salió con código {code}")

        reference = self.args.reference_dir
        if reference is None:
            reference = os.path.join(self.run_dir, "reference")
            for client in clients:
                index = client.rsplit("_", 1)[1]
                shutil.copytree(f"data/output/output_{index}", os.path.join(reference, f"results_{index}"))
        missing = [path for client in clients for q in QUERIES
                   if not os.path.isfile(path := os.path.join(
                       reference, f"results_{client.rsplit('_', 1)[1]}", f"query_{q}_result.txt"))]
        if missing:
            raise ScenarioError(f"faltan resultados de referencia, p. ej. {missing[0]}")
        console.say("ESCENARIO", f"Referencia: {os.path.relpath(reference, REPO_ROOT)}")
        return reference

    # Fase 3
    def on_loop_line(self, line):
        with self.lock:
            self.loop_lines.append(line)
            if match := RUN_STARTED_RE.search(line):
                self.active_runs.add(match.group(1))
            elif match := RUN_ENDED_RE.search(line):
                self.active_runs.discard(match.group(1))
        if line.strip():
            console.say("CLIENTES", re.sub(r"^\[CLIENTS LOOP [\d:]+\] ", "", line))

    def on_chaos_line(self, line):
        # La hora de la baja es la del intento: la señal llega antes de que `docker kill`
        # retorne, y un reinicio no puede quedar "antes" de la baja que lo provocó.
        if node := parse_kill_attempt(line):
            with self.lock:
                busy = len(self.active_runs)
                self.pending_kill = (node, time.time(), busy)
            console.say("CHAOS", f"mata {node} (clientes procesando: {busy})")
        elif node := parse_kill(line):
            with self.lock:
                if self.pending_kill and self.pending_kill[0] == node:
                    _, killed_at, busy = self.pending_kill
                    self.kills.append((node, killed_at, busy > 0))
                    self.pending_kill = None
        else:
            console.say("CHAOS", re.sub(r"^\[CHAOS MONKEY [\d:]+\] ", "", line))

    def inject_failures(self, reference):
        console.say("ESCENARIO", f"Fase 3/5: bajas al azar cada {self.args.kill_interval_sec}s "
                                 f"durante {self.args.duration_sec}s")
        self.since = time.time()
        # Reinicios sin que nadie matara nada: la referencia no fue del todo "sin fallas".
        self.early_restarts = sorted({node for node, at in self.collect_restarts(since=0) if at < self.since})
        if self.early_restarts:
            console.say("ESCENARIO", f"AVISO: reiniciados antes del chaos: {', '.join(self.early_restarts)}")
        for prefix, (tag, pattern) in LIVE_LOGS.items():
            self.followers += [LogFollower(name, tag, pattern, self.since) for name in self.named(prefix)]
        self.loop, loop_reader = spawn(
            [sys.executable, "-u", "scripts/clients_loop.py", "--compose-file", self.args.compose_file,
             "--duration", str(self.args.duration_sec), "--reference-dir", reference,
             "--runs-dir", os.path.join(self.run_dir, "runs"),
             "--drain-timeout", str(self.args.drain_timeout_sec)], self.on_loop_line)
        deadline = time.time() + self.args.duration_sec
        time.sleep(3)  # para que la primera baja ya encuentre clientes procesando
        self.chaos, chaos_reader = spawn(
            [sys.executable, "-u", "scripts/chaos_monkey.py", "--config", self.args.chaos_config,
             "--compose-file", self.args.compose_file, "--interval", str(self.args.kill_interval_sec)],
            self.on_chaos_line)
        while time.time() < deadline:
            if self.chaos.poll() is not None:
                self.errors.append(f"el chaos monkey terminó antes de tiempo (código {self.chaos.returncode})")
                break
            time.sleep(0.5)
        stop_process(self.chaos)
        chaos_reader.join(10)
        console.say("ESCENARIO", "Chaos detenido; esperando a los clientes en curso y validando")
        try:
            # El margen extra cubre la comparación de resultados al final del loop.
            self.loop.wait(self.args.duration_sec + self.args.drain_timeout_sec + 300)
        except subprocess.TimeoutExpired:
            self.errors.append("clients_loop no terminó a tiempo")
            stop_process(self.loop)
        loop_reader.join(10)

    # Fase 4
    def is_running(self, container):
        result = run(["docker", "inspect", "-f", "{{.State.Running}}", container], check=False)
        return result.stdout.strip() == "true"

    def collect_restarts(self, since=None):
        restarts = []
        since = self.since if since is None else since
        for checker in self.named("health_checker"):
            logs = run(["docker", "logs", "-t", "--since", docker_ts(since), checker], check=False)
            restarts += parse_restarts(logs.stdout + logs.stderr)
        return restarts

    def check_revivals(self):
        kills = [(node, at) for node, at, _ in self.kills]
        nodes = [s for s in self.services if not s.startswith("client_")]
        deadline = time.time() + self.args.revive_timeout_sec
        while True:
            matched = match_revivals(kills, self.collect_restarts())
            down = [n for n in nodes if not self.is_running(n)]
            if (not down and all(r is not None for _, _, r in matched)) or time.time() > deadline:
                return matched, down
            time.sleep(2)

    def queued_messages(self):
        """{cola: mensajes} de las colas no vacías, o None si no se pudo consultar."""
        result = run(["docker", "exec", "rabbitmq", "rabbitmqctl", "-q", "--formatter", "json",
                      "list_queues", "name", "messages"], check=False)
        try:
            return {q["name"]: q["messages"] for q in json.loads(result.stdout) if q["messages"]}
        except (ValueError, KeyError, TypeError):
            return None

    def check_cleanup(self):
        deadline = time.time() + self.args.cleanup_timeout_sec
        while True:
            residual, queues = residual_client_state("data/state"), self.queued_messages()
            if (not residual and queues == {}) or time.time() > deadline:
                return residual, queues
            time.sleep(2)

    def verify(self):
        console.say("ESCENARIO", "Fase 4/5: verificando reinicios, limpieza y resultados")
        matched, down = self.check_revivals()
        residual, queues = self.check_cleanup()
        with self.lock:
            clients = parse_loop_output(self.loop_lines)
        busy = sum(1 for _, _, was_busy in self.kills if was_busy)
        failures = find_failures(matched, down, clients, residual, queues, busy,
                                 self.args.min_kills, self.errors)
        if self.loop.returncode != 0 and not clients["differ"]:
            failures.append(f"clients_loop salió con código {self.loop.returncode}")
        return matched, down, clients, residual, queues, failures

    # Fase 5
    def report(self, reference, matched, down, clients, residual, queues, failures):
        busy = {(node, at): was_busy for node, at, was_busy in self.kills}
        revived = sum(1 for _, _, r in matched if r is not None)
        lines = [
            f"# Bajas al azar — RESULTADO: {'OK' if not failures else 'FALLA'}",
            "",
            f"- Duración del chaos: {self.args.duration_sec}s, una baja cada {self.args.kill_interval_sec}s",
            f"- Referencia: {os.path.relpath(reference, REPO_ROOT)}",
            f"- Reinicios del health checker antes del chaos: {', '.join(self.early_restarts) or 'ninguno'}",
            "",
            "## Bajas",
            "",
            "| # | Hora | Nodo | Clientes procesando | Reinicio pedido a los |",
            "|---|---|---|---|---|",
        ]
        for i, (node, at, restarted_at) in enumerate(matched, 1):
            delay = "**SIN REVIVIR**" if restarted_at is None else f"{restarted_at - at:.1f}s"
            lines.append(f"| {i} | {clock(at)} | {node} | {'sí' if busy[(node, at)] else 'no'} | {delay} |")
        gateways = sum(1 for node, _, _ in matched if node.startswith("gateway_"))
        lines += [
            "",
            "## Resumen",
            "",
            "```",
            f"Bajas: {len(matched)} (gateways: {gateways}) | revividas: {revived} | "
            f"sin revivir: {len(matched) - revived}",
            f"Corridas de clientes: OK {len(clients['ok'])} | DIFIEREN {len(clients['differ'])} | "
            f"caídas {len(clients['crashed'])} | colgadas {len(clients['stuck'])}",
            f"Contenedores caídos al final: {', '.join(down) or 'ninguno'}",
            f"Directorios de estado de clientes: {len(residual)} | colas con mensajes: "
            f"{'sin datos' if queues is None else len(queues)}",
            f"RESULTADO: {'OK' if not failures else 'FALLA'}",
            "```",
        ]
        if failures:
            lines += ["", "## Motivos de falla", ""] + [f"- {f}" for f in failures]
        text = "\n".join(lines) + "\n"
        path = os.path.join(self.run_dir, "report.md")
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)
        print("\n" + text, flush=True)
        console.say("ESCENARIO", f"Informe: {os.path.relpath(path, REPO_ROOT)}")

    # Cierre
    def down(self):
        for args in (["stop", "-t", "5"], ["down", "-v", "--remove-orphans"]):
            subprocess.run(self.compose + args, capture_output=True, start_new_session=True)

    def close(self):
        stop_process(self.chaos)
        stop_process(self.loop)
        for follower in self.followers:
            follower.stop()
        if not self.stack_started:
            return
        with open(os.path.join(self.run_dir, "containers.log"), "w") as logs:
            subprocess.run(self.compose + ["logs", "-t", "--no-color"], stdout=logs,
                           stderr=subprocess.STDOUT, start_new_session=True)
        if self.args.keep_up:
            console.say("ESCENARIO", f"Sistema levantado (--keep-up). Para bajarlo: "
                                     f"{' '.join(self.compose)} down -v --remove-orphans")
            return
        console.say("ESCENARIO", "Bajando el sistema")
        self.down()
        try:
            self.clean_state()
        except ScenarioError as error:
            console.say("ESCENARIO", f"No se pudo limpiar data/state: {error}")

    def clean_state(self):
        run(["docker", "run", "--rm", "-v", f"{REPO_ROOT}/data/state:/state", "busybox",
             "sh", "-c", "rm -rf /state/*"])

    def execute(self):
        os.makedirs(self.run_dir, exist_ok=True)
        console.file = open(os.path.join(self.run_dir, "console.log"), "w", encoding="utf-8")
        self.prepare()
        reference = self.build_reference()
        self.inject_failures(reference)
        matched, down, clients, residual, queues, failures = self.verify()
        console.say("ESCENARIO", "Fase 5/5: informe")
        self.report(reference, matched, down, clients, residual, queues, failures)
        return 1 if failures else 0


def parse_args(argv=None):
    pre = argparse.ArgumentParser(add_help=False)
    pre.add_argument("--config", default=CONFIG_PATH)
    known, _ = pre.parse_known_args(argv)
    with open(known.config, "r", encoding="utf-8") as f:
        config = json.load(f)

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", default=CONFIG_PATH, help="Archivo de configuración del escenario")
    parser.add_argument("--duration", dest="duration_sec", type=int, help="Segundos de bajas al azar")
    parser.add_argument("--kill-interval", dest="kill_interval_sec", type=float, help="Segundos entre bajas")
    parser.add_argument("--min-kills", type=int, help="Mínimo de bajas para dar la prueba por válida")
    parser.add_argument("--reference-dir", help="Directorio con results_N/ a usar como referencia "
                                                "(por defecto, la corrida sin fallas de la fase 2)")
    parser.add_argument("--keep-up", action="store_true", help="No bajar el sistema al terminar")
    parser.set_defaults(**config)
    args = parser.parse_args(argv)
    if args.reference_dir:
        args.reference_dir = os.path.abspath(args.reference_dir)
    return args


def main():
    args = parse_args()
    os.chdir(REPO_ROOT)

    def interrupt(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGINT, interrupt)
    signal.signal(signal.SIGTERM, interrupt)
    scenario = Scenario(args)
    try:
        return scenario.execute()
    except KeyboardInterrupt:
        console.say("ESCENARIO", "Interrumpido")
        return 130
    except ScenarioError as error:
        console.say("ESCENARIO", f"ERROR: {error}")
        return 2
    finally:
        # Un segundo Ctrl+C no debe dejar el sistema a medio bajar.
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        scenario.close()


if __name__ == "__main__":
    raise SystemExit(main())
