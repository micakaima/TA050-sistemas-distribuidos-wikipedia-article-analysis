import yaml, os, json, argparse

CONFIG_FILE_PATH = "./scripts/configs/update_docker_compose_config.json"
REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

def load_config(config_path=CONFIG_FILE_PATH):
    if not os.path.exists(config_path):
        raise FileNotFoundError("Config file not found")
    with open(config_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    return flatten_dict(data)


def flatten_dict(d, result=None):
    if result is None:
        result = {}
    for k, v in d.items():
        if isinstance(v, dict):
            flatten_dict(v, result)
        else:
            result[k] = v
    return result


def adjust_paths_for_output(docker_compose, output_path):
    output_dir = os.path.abspath(os.path.dirname(output_path))
    base = os.path.relpath(REPO_ROOT, output_dir)
    if base != ".":
        _adjust_node(docker_compose, base)
    return docker_compose


def _rebase_path(path, base):
    if path == ".":
        return base
    if path.startswith("./"):
        return f"{base}/{path[2:]}"
    return path


def _adjust_node(node, base):
    if isinstance(node, dict):
        for key, item in node.items():
            if isinstance(item, str) and (key == "context" or item.startswith("./")):
                node[key] = _rebase_path(item, base)
            else:
                _adjust_node(item, base)
    elif isinstance(node, list):
        for index, item in enumerate(node):
            if isinstance(item, str) and item.startswith("./"):
                node[index] = _rebase_path(item, base)
            else:
                _adjust_node(item, base)


DEFAULT_SNAPSHOT_MIN_BYTES = 4 * 1024 * 1024


def persistence_env(config):
    """Variables de persistencia. Las ajustables aceptan un override desde el entorno del host,
    p. ej. `PREFETCH_COUNT=50 COMMIT_BATCH_SIZE=50 docker compose up`, sin regenerar el compose."""
    tunables = [
        "prefetch_count",
        "commit_batch_size",
        "commit_interval_ms",
        "fsync_enabled",
        "duplicate_send_prob",
        "trace_messages",
    ]
    env = [f"{key.upper()}=${{{key.upper()}:-{config[key]}}}" for key in tunables]
    # Umbral de compactación del WAL en snapshot; opcional para no romper configs viejas.
    snapshot_min_bytes = config.get("snapshot_min_bytes", DEFAULT_SNAPSHOT_MIN_BYTES)
    env.append(f"SNAPSHOT_MIN_BYTES=${{SNAPSHOT_MIN_BYTES:-{snapshot_min_bytes}}}")
    return env + [
        f"STATE_DIR={config['state_dir']}",
        f"TOMBSTONE_TTL_SEC={config['tombstone_ttl_sec']}",
    ]

def add_persistence(docker_compose, config, monitored_types):
    """Agrega las variables de persistencia y un volumen de estado a gateways y workers.
    El gateway guarda ahí los clientes activos, para abortarlos si cae."""
    for service_name, service_def in docker_compose["services"].items():
        if not any(service_name.startswith(f"{node_type}_") for node_type in monitored_types):
            continue
        service_def["environment"].extend(persistence_env(config))
        volume = f"{config['host_state_dir']}/{service_name}:{config['state_dir']}"
        service_def.setdefault("volumes", []).append(volume)

def add_log_level(docker_compose):
    """Nivel de log de nuestros nodos. Se cambia sin regenerar el compose, p. ej.
    `LOG_LEVEL=debug docker compose up`."""
    for service_name, service_def in docker_compose["services"].items():
        if service_name != "rabbitmq":
            service_def.setdefault("environment", []).append("LOG_LEVEL=${LOG_LEVEL:-info}")

def generate_client_containers(docker_compose, config):
    for i in range(config["cant_clients"]):
        container_name = f"client_{i}"
        depends_list = ["load_balancer"]
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/client/Dockerfile"
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                f"INPUT_DIR=/input/input_{i}",
                f"OUTPUT_DIR=/output/output_{i}",
                "LOAD_BALANCER_HOST=load_balancer",
                "LOAD_BALANCER_PORT=5678",
                f"CONNECTION_ATTEMPS={config["connection_attempts"]}",
                f"CONNECTION_ATTEMPTS_DELAY_MS={config["connection_attempts_delay_ms"]}",
                f"BATCH_SIZE={config["client_batch_size"]}"
            ],
            "volumes": [
                "./data/input:/input",
                "./data/output:/output"
            ]
        }

def generate_column_filter_containers(docker_compose, config):
    for i in range(config["cant_column_filters"]):
        container_name = f"column_filter_{i}"
        depends_list = [f"vocabulary_extractor_{j}" for j in range(config["cant_vocabulary_extractors"])]
        for k in range(config["cant_year_filters"]):
            depends_list.append(f"year_filter_{k}")
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/workers/column_filter/Dockerfile",
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                f"ID={i}",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                "COLUMN_FILTER_PREFIX=raw_articles",
                f"YEAR_FILTER_AMOUNT={config["cant_year_filters"]}",
                "YEAR_FILTER_PREFIX=2020_candidates",
                f"VOCABULARY_EXTRACTOR_AMOUNT={config["cant_vocabulary_extractors"]}",
                "VOCABULARY_EXTRACTOR_PREFIX=raw_abstracts",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ]
        }

def generate_year_filter_containers(docker_compose, config):
    for i in range(config["cant_year_filters"]):
        container_name = f"year_filter_{i}"
        depends_list = [f"english_filter_{j}" for j in range(config["cant_english_filters"])]
        for k in range(config["cant_bio_filters"]):
            depends_list.append(f"bio_filter_{k}")
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/workers/year_filter/Dockerfile",
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                f"ID={i}",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                "YEAR_FILTER_PREFIX=2020_candidates",
                f"ENGLISH_FILTER_AMOUNT={config["cant_english_filters"]}",
                "ENGLISH_FILTER_PREFIX=en_candidates",
                f"BIO_FILTER_AMOUNT={config["cant_bio_filters"]}",
                "BIO_FILTER_PREFIX=bio_candidates",
                "YEAR=2020",
                f"COLUMN_FILTER_AMOUNT={config["cant_column_filters"]}",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ]
        }

def generate_english_filter_containers(docker_compose, config):
    for i in range(config["cant_english_filters"]):
        container_name = f"english_filter_{i}"
        depends_list = [f"q1_aggregator_{j}" for j in range(config["cant_q1_aggregators"])]
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/workers/english_filter/Dockerfile",
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                f"ID={i}",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                "ENGLISH_FILTER_PREFIX=en_candidates",
                "Q1_AGGREGATOR_PREFIX=q1_results",
                f"Q1_AGGREGATOR_AMOUNT={config['cant_q1_aggregators']}",
                f"YEAR_FILTER_AMOUNT={config['cant_year_filters']}",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ]
        }

def generate_bio_filter_containers(docker_compose, config):
    for i in range(config["cant_bio_filters"]):
        container_name = f"bio_filter_{i}"
        depends_list = [f"image_downloader_{j}" for j in range(config["cant_image_downloaders"])]
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/workers/bio_filter/Dockerfile",
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                f"ID={i}",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                "BIO_FILTER_PREFIX=bio_candidates",
                f"IMAGE_DOWNLOADER_AMOUNT={config['cant_image_downloaders']}",
                "IMAGE_DOWNLOADER_PREFIX=biography_metadata",
                f"YEAR_FILTER_AMOUNT={config['cant_year_filters']}",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ]
        }

def generate_image_downloader_containers(docker_compose, config):
    for i in range(config["cant_image_downloaders"]):
        container_name = f"image_downloader_{i}"
        depends_list = [f"q2_aggregator_{j}" for j in range(config["cant_q2_aggregators"])]
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/workers/image_downloader/Dockerfile",
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "volumes": [f"{config['storage_host_dir']}:{config['storage_dir']}"],
            
            "environment": [
                f"ID={i}",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                "IMAGE_DOWNLOADER_PREFIX=biography_metadata",
                "Q2_AGGREGATOR_PREFIX=q2_results",
                f"Q2_AGGREGATOR_AMOUNT={config['cant_q2_aggregators']}",
                f"BIO_FILTER_AMOUNT={config['cant_bio_filters']}",
                f"MAX_DOWNLOAD_RETRIES={config['max_download_retries']}",
                f"CLIENT_TIMEOUT={config['client_timeout']}",
                f"USER_AGENT={config['user_agent']}_{i}",
                f"TIME_LIMIT={config['time_limit']}",
                f"STORAGE_DIR={config['storage_dir']}",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ] + rate_limit_env(config)
        }


def rate_limit_env(config):
    """Coordinacion del rate limit de la API entre los image_downloaders (lider elegido con Bully).
    Los parametros aceptan un override desde el entorno del host, sin regenerar el compose."""
    tunables = {
        "RL_MAX_PAUSE_SEC": config["rl_max_pause_sec"],
        "STORAGE_READ": str(config["storage_read"]).lower(),
        "STORAGE_WRITE": str(config["storage_write"]).lower(),
    }
    env = [f"{key}=${{{key}:-{value}}}" for key, value in tunables.items()]
    return env + [
        f"IMAGE_DOWNLOADER_AMOUNT={config['cant_image_downloaders']}",
        f"ELECTION_PORT={config['rl_election_port']}",
        f"RATE_COORD_PORT={config['rl_coord_port']}",
        f"CONNECTION_ATTEMPTS={config['rl_connection_attempts']}",
        f"CONNECTION_ATTEMPTS_DELAY_MS={config['rl_connection_attempts_delay_ms']}",
        f"ELECTION_TIMEOUT_SEC={config['rl_election_timeout_sec']}",
        f"COORDINATOR_TIMEOUT_SEC={config['rl_coordinator_timeout_sec']}",
        f"INITIAL_WAIT_TIME_SEC={config['rl_initial_wait_time_sec']}",
        f"RL_HEARTBEAT_MS={config['rl_heartbeat_ms']}",
        f"RL_LEADER_TIMEOUT_MS={config['rl_leader_timeout_ms']}",
        f"RL_SYNC_WINDOW_MS={config['rl_sync_window_ms']}",
        f"RL_DEFAULT_RETRY_AFTER_SEC={config['rl_default_retry_after_sec']}",
    ]


def generate_vocabulary_extractor_containers(docker_compose, config):
    for i in range(config["cant_vocabulary_extractors"]):
        container_name = f"vocabulary_extractor_{i}"
        depends_list = [f"year_splitter_{j}" for j in range(config["cant_year_splitters"])]
        for k in range(config["cant_shared_words_aggregators"]):
            depends_list.append(f"shared_words_aggregator_{k}")
        for l in range(config["cant_partial_top_aggregators"]):
            depends_list.append(f"partial_top_aggregator_{l}")
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/workers/vocabulary_extractor/Dockerfile",
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                f"ID={i}",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                "VOCABULARY_EXTRACTOR_PREFIX=raw_abstracts",
                "OUTPUT_QUEUE=word_count",
                f"SHARED_WORDS_AGGREGATOR_AMOUNT={config['cant_shared_words_aggregators']}",
                "SHARED_WORDS_AGGREGATOR_PREFIX=shared_words_candidates",
                f"PARTIAL_TOP_AGGREGATOR_AMOUNT={config['cant_partial_top_aggregators']}",
                "PARTIAL_TOP_AGGREGATOR_PREFIX=partial_top_candidates",
                f"YEAR_SPLITTER_AMOUNT={config['cant_year_splitters']}",
                "YEAR_SPLITTER_PREFIX=year_splitter",
                f"COLUMN_FILTER_AMOUNT={config['cant_column_filters']}",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ]
        }

def generate_above_average_filter_containers(docker_compose, config):
    for i in range(config["cant_above_average_filters"]):
        container_name = f"above_average_filter_{i}"
        depends_list = [f"q5_aggregator_{j}" for j in range(config["cant_q5_aggregators"])]
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/workers/above_average_filter/Dockerfile"
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                f"ID={i}",
                "ABOVE_AVERAGE_FILTER_PREFIX_DATA=above_average_filter_data",
                "ABOVE_AVERAGE_FILTER_PREFIX_AVERAGE=above_average_filter_average",
                f"YEAR_SPLITTER_AMOUNT={config['cant_year_splitters']}",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                "Q5_AGGREGATOR_PREFIX=q5_results",
                f"Q5_AGGREGATOR_AMOUNT={config['cant_q5_aggregators']}",
                f"BATCH_SIZE={config['above_average_filter_batch_size']}",
                f"OLD_ARTICLES_AVERAGER_AMOUNT={config['cant_old_articles_averagers']}",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ]
        }

def generate_old_articles_averager_containers(docker_compose, config):
    for i in range(config["cant_old_articles_averagers"]):
        container_name=f"old_articles_averager_{i}"
        depends_list = [f"above_average_filter_{j}" for j in range(config["cant_above_average_filters"])]
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/workers/old_articles_averager/Dockerfile"
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                f"ID={i}",
                "OLD_ARTICLES_AVERAGER_PREFIX=old_articles_averager",
                f"ABOVE_AVERAGE_FILTER_AMOUNT={config['cant_above_average_filters']}",
                "ABOVE_AVERAGE_FILTER_PREFIX_AVERAGE=above_average_filter_average",
                f"YEAR_SPLITTER_AMOUNT={config['cant_year_splitters']}",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ]
        }

def generate_shared_words_aggregator_containers(docker_compose, config):
    for i in range(config["cant_shared_words_aggregators"]):
        container_name = f"shared_words_aggregator_{i}"
        depends_list = [f"q3_aggregator_{j}" for j in range(config["cant_q3_aggregators"])]
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/workers/shared_words_aggregator/Dockerfile"
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                f"ID={i}",
                "SHARED_WORDS_AGGREGATOR_PREFIX=shared_words_candidates",
                "Q3_AGGREGATOR_PREFIX=q3_results",
                f"Q3_AGGREGATOR_AMOUNT={config['cant_q3_aggregators']}",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                f"RESULT_BATCH_SIZE={config["shared_words_aggregator_batch_size"]}",
                f"VOCABULARY_EXTRACTOR_AMOUNT={config['cant_vocabulary_extractors']}",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ]
        }

def generate_partial_top_aggregator_containers(docker_compose, config):
    for i in range(config["cant_partial_top_aggregators"]):
        container_name=f"partial_top_aggregator_{i}"
        depends_list = [f"q4_aggregator_{j}" for j in range(config["cant_q4_aggregators"])]
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/workers/partial_top_aggregator/Dockerfile"
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                f"ID={i}",
                "PARTIAL_TOP_AGGREGATOR_PREFIX=partial_top_candidates",
                "Q4_AGGREGATOR_PREFIX=q4_results",
                f"Q4_AGGREGATOR_AMOUNT={config['cant_q4_aggregators']}",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                f"VOCABULARY_EXTRACTOR_AMOUNT={config['cant_vocabulary_extractors']}",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ]
        }

def generate_result_aggregators(docker_compose, config):
    for i in range(1, 6):
        cant_aggregators = config.get(f"cant_q{i}_aggregators", 1)
        for j in range(cant_aggregators):
            container_name = f"q{i}_aggregator_{j}"
            input_exchange_prefix = f"q{i}_results"
            environment_vars = [
                f"ID={j}",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                f"INPUT_EXCHANGE_PREFIX={input_exchange_prefix}",
                "GATEWAY_PREFIX=gateway",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ]
            if i == 1:
                environment_vars.append(f"ENGLISH_FILTER_AMOUNT={config['cant_english_filters']}")
            elif i == 2:
                environment_vars.append(f"IMAGE_DOWNLOADER_AMOUNT={config['cant_image_downloaders']}")
            elif i == 3:
                environment_vars.append(f"SHARED_WORDS_AGGREGATOR_AMOUNT={config['cant_shared_words_aggregators']}")
            elif i == 4:
                environment_vars.append(f"PARTIAL_TOP_AGGREGATOR_AMOUNT={config['cant_partial_top_aggregators']}")
            elif i == 5:
                environment_vars.append(f"ABOVE_AVERAGE_FILTER_AMOUNT={config['cant_above_average_filters']}")
            depends_list = [f"gateway_{k}" for k in range(config["cant_gateways"])]
            docker_compose["services"][container_name] = {
                "build": {
                    "context": ".",
                    "dockerfile": f"src/workers/result_aggregator/q{i}_result_aggregator/Dockerfile"
                },
                "container_name": container_name,
                "depends_on": depends_list,
                "environment": environment_vars
            }

def generate_year_splitter_containers(docker_compose, config):
    for i in range(config["cant_year_splitters"]):
        container_name = f"year_splitter_{i}"        
        depends_list = [f"old_articles_averager_{j}" for j in range(config["cant_old_articles_averagers"])]
        for k in range(config["cant_above_average_filters"]):
            depends_list.append(f"above_average_filter_{k}")
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/workers/year_splitter/Dockerfile",
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                f"ID={i}",
                "YEAR_SPLITTER_PREFIX=year_splitter",
                f"OLD_ARTICLES_AVERAGER_AMOUNT={config["cant_old_articles_averagers"]}",
                "OLD_ARTICLES_AVERAGER_PREFIX=old_articles_averager",
                f"ABOVE_AVERAGE_FILTER_AMOUNT={config["cant_above_average_filters"]}",
                "ABOVE_AVERAGE_FILTER_PREFIX_DATA=above_average_filter_data",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                "INPUT_QUEUE=word_count",
                f"VOCABULARY_EXTRACTOR_AMOUNT={config["cant_vocabulary_extractors"]}",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ]
        }

def generate_gateway_containers(docker_compose, config):
    for i in range(config["cant_gateways"]):
        container_name = f"gateway_{i}"    
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/gateway/Dockerfile",
            },
            "container_name": container_name,
            "depends_on": {
                "rabbitmq": {
                    "condition": "service_healthy"
                }
            },
            "environment": [
                f"ID={i}",
                f"SERVER_HOST=gateway_{i}",
                "SERVER_PORT=5679",
                "OUTPUT_QUEUE=results",
                "MOM_HOST=rabbitmq",
                "MOM_PORT=5672",
                f"COLUMN_FILTER_AMOUNT={config["cant_column_filters"]}",
                "COLUMN_FILTER_PREFIX=raw_articles",
                "GATEWAY_PREFIX=gateway",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ]
        }

def generate_health_checker_containers(docker_compose, config):
    monitored_types = config["monitored_types"]
    target_containers = []
    for service_name, service_def in docker_compose["services"].items():
        if any(service_name.startswith(f"{node_type}_") for node_type in monitored_types):
            target_containers.append(service_def.get("container_name", service_name))
    monitored_nodes_str = ",".join(target_containers)
    depends_list = [f"column_filter_{j}" for j in range(config["cant_column_filters"])]
    for i in range(config["cant_health_checkers"]):
        container_name = f"health_checker_{i}"
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/health_checker/Dockerfile",
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                f"ID={i}",
                f"MONITORED_NODES={monitored_nodes_str}",
                "HEALTH_CHECKER_PREFIX=health_checker",
                f"HEALTH_CHECKER_AMOUNT={config["cant_health_checkers"]}",
                f"CONNECTION_ATTEMPS={config["connection_attempts"]}",
                f"CONNECTION_ATTEMPS_DELAY_MS={config["connection_attempts_delay_ms"]}",
                f"ELECTION_PORT={config["election_port"]}",
                f"ELECTION_TIMEOUT_SEC={config["election_timeout_sec"]}",
                f"HEART_BEAT_PORT={config["heartbeat_port"]}",
                f"HEARTBEAT_INTERVAL_SEC={config["heartbeat_interval_sec"]}",
                f"HEARTBEAT_TIMEOUT_MS={config["heartbeat_timeout_ms"]}",
                f"MAX_MISSED_HEARTBEATS={config["max_missed_heartbeats"]}",
                f"COORDINATOR_TIMEOUT_SEC={config["coordinator_timeout_sec"]}",
                f"LEADER_DEAD_TIMEOUT_MS={config["leader_dead_timeout_ms"]}",
                f"INITIAL_WAIT_TIME_SEC={config["initial_wait_time_sec"]}",
                f"MONITOR_SERVICE_NODES={config["monitor_service_nodes"]}",
                f"SHOW_HEARTBEAT_LOGS={config["show_heartbeat_logs"]}",
            ],
            "volumes": [
                "/var/run/docker.sock:/var/run/docker.sock",
            ]
        }

def generate_load_balancer(docker_compose, config):
    for i in range(config["cant_load_balancers"]):
        container_name = "load_balancer"
        depends_list = [f"gateway_{j}" for j in range(config["cant_gateways"])]
        for k in range(config["cant_column_filters"]):
            depends_list.append(f"column_filter_{k}")
        docker_compose["services"][container_name] = {
            "build": {
                "context": ".",
                "dockerfile": "src/load_balancer/Dockerfile",
            },
            "container_name": container_name,
            "depends_on": depends_list,
            "environment": [
                "LOAD_BALANCER_HOST=load_balancer",
                "LOAD_BALANCER_PORT=5678",
                "BASE_SERVER_HOST=gateway",
                "BASE_SERVER_PORT=5679",
                f"GATEWAY_AMOUNT={config["cant_gateways"]}"
            ]
        }


def generate_rabbitmq_container(docker_compose, config):
    for i in range(config["cant_rabbit_mq"]):
        container_name = "rabbitmq"
        docker_compose["services"][container_name] = {
            "build": {
                "context": "./src/rabbitmq",
                "dockerfile": "Dockerfile"
            },
            "container_name": container_name,
            "environment": [
                "RABBITMQ_LOG_LEVELS=error",
                # consumer_timeout: tiempo maximo que RabbitMQ tolera un mensaje sin ack. Un
                # image_downloader bloquea su mensaje (sin ack) mientras dura la pausa por rate
                # limit, asi que RL_MAX_PAUSE_SEC debe ser menor que este valor.
                f"RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=-rabbit max_message_size 536870912 -rabbit consumer_timeout ${{RABBITMQ_CONSUMER_TIMEOUT:-{config['rabbitmq_consumer_timeout_ms']}}}"
            ],
            "healthcheck": {
                "interval": "5s",
                "retries": 10,
                "start_period": "50s",
                "test": "rabbitmq-diagnostics check_port_connectivity",
                "timeout": "3s",
            },
            "ports": [
                "5672:5672",
                "15672:15672"
            ],
            "logging": {
                "driver": "none"
            }
        }

def main():
    parser = argparse.ArgumentParser(description="Genera un docker-compose a partir de un archivo de configuracion")
    parser.add_argument("config", nargs="?", default=None, help="Ruta al archivo de configuracion JSON")
    parser.add_argument("--config", dest="config_option", default=None, help="Ruta al archivo de configuracion JSON")
    parser.add_argument("--output", default=None, help="Ruta de salida del docker-compose generado")
    args = parser.parse_args()

    config_path = args.config_option if args.config_option is not None else (args.config if args.config is not None else CONFIG_FILE_PATH)
    config = load_config(config_path)
    output_filename = args.output if args.output is not None else config["output_filename"]

    docker_compose = {
        "services": {}
    }
    generate_client_containers(docker_compose, config)
    generate_gateway_containers(docker_compose, config)
    generate_load_balancer(docker_compose, config)
    generate_rabbitmq_container(docker_compose, config)
    generate_column_filter_containers(docker_compose, config)
    generate_vocabulary_extractor_containers(docker_compose, config)
    generate_shared_words_aggregator_containers(docker_compose, config)
    generate_year_splitter_containers(docker_compose, config)
    generate_old_articles_averager_containers(docker_compose, config)
    generate_above_average_filter_containers(docker_compose, config)
    generate_year_filter_containers(docker_compose, config)
    generate_english_filter_containers(docker_compose, config)
    generate_bio_filter_containers(docker_compose, config)
    generate_image_downloader_containers(docker_compose, config)
    generate_partial_top_aggregator_containers(docker_compose, config)
    generate_result_aggregators(docker_compose, config)
    add_persistence(docker_compose, config, config["monitored_types"])
    generate_health_checker_containers(docker_compose, config)
    add_log_level(docker_compose)

    output_path = os.path.abspath(output_filename)
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    docker_compose = adjust_paths_for_output(docker_compose, output_path)

    with open(output_path, "w") as f:
        yaml.dump(docker_compose, f, indent=True, sort_keys=False)

    print(f"Generated {output_path}")

if __name__ == "__main__":
    main()

    

