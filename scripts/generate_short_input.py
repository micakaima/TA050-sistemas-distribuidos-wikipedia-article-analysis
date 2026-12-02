import argparse
import bisect
import os
import shutil
import kagglehub
import json
import pyarrow as pa
import pyarrow.parquet as pq
from update_docker_compose import flatten_dict

KAGGLE_DATASET_BASE_PATH = "wikimedia-foundation/wikipedia-structured-contents"
KAGGLE_EN_FILE_BASE_PATH = "enwiki/data/enwiki_namespace_0_"
KAGGLE_FR_FILE_BASE_PATH = "frwiki/data/frwiki_namespace_0_"

CONFIG_FILE_PATH = "./scripts/configs/generate_short_input_config.json"

# Filas por lote al leer/escribir. Acota la memoria
BATCH_ROWS = 2000
# Desvio maximo tolerado entre el volumen pedido y el generado antes de avisar.
VOLUME_WARN_TOLERANCE = 0.05
ZSTD_LEVEL = 7
OFFLINE = False

def load_config(config_path=CONFIG_FILE_PATH):
    if not os.path.exists(config_path):
        raise FileNotFoundError("Config file not found")

    with open(config_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    return flatten_dict(data)

def parse_volume_to_bytes(vol_str):
    if not vol_str:
        return None
    vol_str = vol_str.strip().upper()
    units = {
        "KB": 1024,
        "K": 1024,
        "MB": 1024 * 1024,
        "M": 1024 * 1024,
        "GB": 1024 * 1024 * 1024,
        "G": 1024 * 1024 * 1024,
        "B": 1,
    }
    for unit, multiplier in sorted(units.items(), key=lambda x: -len(x[0])):
        if vol_str.endswith(unit):
            num_part = vol_str[:-len(unit)].strip()
            try:
                return int(float(num_part) * multiplier)
            except ValueError:
                break
    try:
        return int(float(vol_str))
    except ValueError:
        raise ValueError(f"Invalid volume format: '{vol_str}'. Valid examples: 50MB, 100M, 1.5GB, 500KB")

# Permite generar archivos parquet de input truncados para un cliente/s con soporte de caché offline y definición por volumen.
#   - Permite especificar el volumen directamente con '-v' / '--volume' (ej. 50MB) o '--volume-per-client' (ej. 20MB).
#   - Cada cliente recibe un archivo EN y uno FR con la MISMA cantidad de filas completas (nunca se trunca un registro).
#   - Prioriza archivos pre-descargados en data/cache con fallback a kagglehub.
def parse_arguments(config):
    parser = argparse.ArgumentParser(description="Generator of short datasets with cache and volume support")
    parser.add_argument("-c", "--client", type=int, default=None, help="Client ID (default: all clients)")
    parser.add_argument("-max", "--max_rows", type=int, default=None, help="Max complete rows per file")
    parser.add_argument("-v", "--volume", type=str, default=None, help="Total target dataset volume (e.g. 50MB, 100MB, 1GB)")
    parser.add_argument("--volume-per-client", type=str, default=None, help="Target volume per client (e.g. 20MB, 50MB)")
    parser.add_argument("--clients", type=int, default=config["num_clients"], help=f"Number of clients (default: {config["num_clients"]})")
    parser.add_argument("--cache-dir", type=str, default=config["cache_base_path"], help=f"Cache directory (default: {config["cache_base_path"]})")
    parser.add_argument("--output-dir", type=str, default=config["input_base_path"], help=f"Where input_<id>/ directories are written (default: {config["input_base_path"]})")
    parser.add_argument("--no-cache", action="store_true", help="Disable cache and force download via kagglehub")
    parser.add_argument("--offline", action="store_true", help="Never download from Kaggle: only use the shards already in the cache")
    parser.add_argument("--dry-run", action="store_true", help="Only print the plan (rows and estimated size per client); write nothing")
    return parser.parse_args()


def backup_existing_inputs_to_cache(cache_dir, config):
    if not os.path.exists(config["input_base_path"]):
        return
    os.makedirs(cache_dir, exist_ok=True)
    for root, _, files in os.walk(config["input_base_path"]):
        for file in files:
            if file.endswith(".parquet") and not file.endswith("-truncated.parquet"):
                src_path = os.path.join(root, file)
                dest_path = os.path.join(cache_dir, file)
                if not os.path.exists(dest_path) and os.path.getsize(src_path) > 1024 * 1024:
                    print(f"[CACHE] Preserving existing dataset into cache: {file} ({os.path.getsize(src_path)} bytes)")
                    shutil.copy2(src_path, dest_path)

def client_dir_path(client_id, config):
    return os.path.join(config["input_base_path"], f"input_{client_id}")

def clean_old_inputs(config, client_id=None):
    """Borra los inputs viejos. Con client_id solo borra el de ese cliente (no toca a los demas)."""
    if client_id is not None:
        shutil.rmtree(client_dir_path(client_id, config), ignore_errors=True)
        os.makedirs(config["input_base_path"], exist_ok=True)
        return
    if os.path.exists(config["input_base_path"]):
        shutil.rmtree(config["input_base_path"])
    os.makedirs(config["input_base_path"])

def create_client_dir(client_id, config):
    client_dir_name = client_dir_path(client_id, config)
    os.makedirs(client_dir_name, exist_ok=True)
    return client_dir_name

def get_dataset_shard(file_base_path, idx, cache_dir, use_cache=True):
    file_name = f"{file_base_path}{idx:05}.parquet"
    base_name = os.path.basename(file_name)
    cached_file = os.path.join(cache_dir, base_name)

    if use_cache and os.path.exists(cached_file) and os.path.getsize(cached_file) > 0:
        print(f"[CACHE] Found exact cached shard: {cached_file}")
        return cached_file

    if OFFLINE:
        return None

    print(f"[KAGGLE] Downloading shard {base_name} ({file_name}) from Kaggle...")
    try:
        dataset_path = kagglehub.dataset_download(KAGGLE_DATASET_BASE_PATH, path=file_name)
        if use_cache:
            os.makedirs(cache_dir, exist_ok=True)
            shutil.copy2(dataset_path, cached_file)
            print(f"[CACHE] Saved downloaded shard to cache: {cached_file}")
            return cached_file
        return dataset_path
    except Exception as e:
        print(f"[WARN] Failed to download {file_name} from Kaggle: {e}")
        if os.path.exists(cached_file) and os.path.getsize(cached_file) > 0:
            return cached_file
        return None

def shard_paths(file_base_path, cache_dir, use_cache):
    """Itera los shards en orden (00000, 00001, ...) hasta que no haya mas."""
    shard_idx = 0
    while True:
        shard_path = get_dataset_shard(file_base_path, shard_idx, cache_dir, use_cache)
        if shard_path is None:
            break
        yield shard_idx, shard_path
        shard_idx += 1


class ShardSizeIndex:
    """Tamaño comprimido acumulado por fila de un idioma, armado con los metadatos de los row groups.

    Permite saber cuantos bytes ocupan las filas [start, start+n) sin leer datos. Dentro de un row group se
    interpola linealmente. Los shards se agregan de a uno y solo hasta donde hace falta.
    """

    def __init__(self, file_base_path, cache_dir, use_cache):
        self.file_base_path = file_base_path
        self.cache_dir = cache_dir
        self.use_cache = use_cache
        self.next_shard = 0
        self.exhausted = False
        self.end_rows = [0]
        self.end_bytes = [0]

    def _add_next_shard(self):
        path = get_dataset_shard(self.file_base_path, self.next_shard, self.cache_dir, self.use_cache)
        if path is None:
            self.exhausted = True
            return
        metadata = pq.ParquetFile(path).metadata
        for g in range(metadata.num_row_groups):
            group = metadata.row_group(g)
            size = sum(group.column(c).total_compressed_size for c in range(group.num_columns))
            self.end_rows.append(self.end_rows[-1] + group.num_rows)
            self.end_bytes.append(self.end_bytes[-1] + size)
        self.next_shard += 1

    def available_rows(self, at_least):
        """Filas disponibles (hasta at_least; menos si se acaban los shards)."""
        while self.end_rows[-1] < at_least and not self.exhausted:
            self._add_next_shard()
        return min(self.end_rows[-1], at_least)

    def cumulative_bytes(self, rows):
        rows = self.available_rows(rows)
        i = bisect.bisect_left(self.end_rows, rows)
        if i == 0:
            return 0.0
        r0, r1 = self.end_rows[i - 1], self.end_rows[i]
        b0, b1 = self.end_bytes[i - 1], self.end_bytes[i]
        return b0 + (b1 - b0) * (rows - r0) / (r1 - r0)


def plan_rows_per_client(target_bytes_per_client, num_clients, en_index, fr_index):
    """Cantidad de filas (igual para EN y FR) de cada cliente para que EN+FR ocupen ~target_bytes.

    Los clientes se reparten filas consecutivas: el cliente c empieza donde termino el c-1. Devuelve
    (rows_por_cliente, bytes_estimados_por_cliente).
    """
    def size(start, rows):
        return (en_index.cumulative_bytes(start + rows) - en_index.cumulative_bytes(start)
                + fr_index.cumulative_bytes(start + rows) - fr_index.cumulative_bytes(start))

    def rows_available(start, wanted):
        """Filas disponibles desde start (hasta wanted) en ambos idiomas. Solo carga los shards necesarios."""
        return min(en_index.available_rows(start + wanted), fr_index.available_rows(start + wanted)) - start

    rows_per_client, estimated = [], []
    start = 0
    for client in range(num_clients):
        hi, exhausted = 1000, False
        while True:
            available = rows_available(start, hi)
            if available < hi:
                hi, exhausted = max(available, 0), True
                break
            if size(start, hi) >= target_bytes_per_client:
                break
            hi *= 2
        if hi <= 0:
            print(f"[WARN] No rows left in the dataset for client {client}")
            rows_per_client.append(0)
            estimated.append(0)
            continue
        lo = 1
        while lo < hi:
            mid = (lo + hi) // 2
            if size(start, mid) >= target_bytes_per_client:
                hi = mid
            else:
                lo = mid + 1
        rows_per_client.append(lo)
        estimated.append(size(start, lo))
        if exhausted and size(start, lo) < target_bytes_per_client * (1 - VOLUME_WARN_TOLERANCE):
            print(f"[WARN] Dataset exhausted: client {client} gets {lo:,} rows (~{size(start, lo) / 2**20:.1f} MB)")
        start += lo
    return rows_per_client, estimated


def parquet_compression(parquet_file):
    """Compresion del shard de origen (para que el archivo generado pese lo mismo que sus filas originales)."""
    name = str(parquet_file.metadata.row_group(0).column(0).compression).lower()
    return "none" if name == "uncompressed" else name


def download_and_distribute(file_base_path, client_targets, rows_per_client, start_row, lang, cache_dir, use_cache):
    """Escribe, para cada cliente de client_targets, rows_per_client[i] filas completas consecutivas.

    start_row: filas del dataset a saltear antes de empezar (las de los clientes anteriores).
    """
    if not client_targets:
        return

    skip_rows = start_row
    current_target_idx = 0
    writer = None
    output_filename = None
    client_rows_written = 0

    def close_writer(partial=False):
        nonlocal writer
        writer.close()
        writer = None
        size_mb = os.path.getsize(output_filename) / (1024 * 1024)
        label = " (parcial)" if partial else ""
        print(f"[INPUT] Created {output_filename}{label}: {client_rows_written:,} complete rows ({size_mb:.2f} MB)")

    for shard_idx, shard_path in shard_paths(file_base_path, cache_dir, use_cache):
        parquet_file = pq.ParquetFile(shard_path)
        shard_rows = parquet_file.metadata.num_rows

        # Saltear shards enteros sin leerlos
        if skip_rows >= shard_rows:
            skip_rows -= shard_rows
            continue

        schema = parquet_file.schema.to_arrow_schema()
        compression = parquet_compression(parquet_file)

        for batch in parquet_file.iter_batches(batch_size=BATCH_ROWS):
            table = pa.Table.from_batches([batch])
            offset = 0
            if skip_rows > 0:
                if skip_rows >= table.num_rows:
                    skip_rows -= table.num_rows
                    continue
                offset = skip_rows
                skip_rows = 0

            while offset < table.num_rows and current_target_idx < len(client_targets):
                if writer is None:
                    _, target_dir = client_targets[current_target_idx]
                    output_filename = os.path.join(target_dir, f"{lang}-truncated.parquet")
                    level = ZSTD_LEVEL if compression == "zstd" else None
                    writer = pq.ParquetWriter(output_filename, schema, compression=compression, compression_level=level)
                    client_rows_written = 0

                rows_needed = rows_per_client[current_target_idx] - client_rows_written
                take = min(rows_needed, table.num_rows - offset)
                if take > 0:
                    writer.write_table(table.slice(offset, take))
                client_rows_written += take
                offset += take

                if client_rows_written >= rows_per_client[current_target_idx]:
                    close_writer()
                    current_target_idx += 1

            if current_target_idx >= len(client_targets):
                break

        if current_target_idx >= len(client_targets):
            break

    if writer is not None:
        close_writer(partial=True)


def report_volumes(client_targets, target_bytes_per_client):
    total_bytes = 0
    total_files = 0
    for client_id, c_dir in client_targets:
        client_bytes = 0
        for fname in os.listdir(c_dir):
            fpath = os.path.join(c_dir, fname)
            if os.path.isfile(fpath):
                client_bytes += os.path.getsize(fpath)
                total_files += 1
        total_bytes += client_bytes
        line = f"[INPUT] Client {client_id}: {client_bytes / 2**20:.2f} MB"
        if target_bytes_per_client:
            deviation = (client_bytes - target_bytes_per_client) / target_bytes_per_client
            line += f" (target {target_bytes_per_client / 2**20:.2f} MB, {deviation:+.1%})"
            if abs(deviation) > VOLUME_WARN_TOLERANCE:
                line += "  [WARN: volume off target]"
        print(line)

    total_mb = total_bytes / (1024 * 1024)
    print(f"[INPUT RESUMEN] Total generated: {total_mb:.2f} MB in {total_files} file/s ({total_bytes:,} bytes)")


def main():
    config = load_config()
    args = parse_arguments(config)
    config["input_base_path"] = args.output_dir
    use_cache = not args.no_cache
    global OFFLINE
    OFFLINE = args.offline

    # Clientes a generar. Con -c solo ese, pero el reparto de filas se calcula siempre desde el cliente 0:
    # el cliente K recibe las mismas filas que si se generaran todos.
    if args.client is not None:
        client_ids = [args.client]
        clients_to_plan = args.client + 1
    else:
        client_ids = list(range(args.clients))
        clients_to_plan = args.clients

    target_bytes_per_client = None
    if args.volume_per_client:
        target_bytes_per_client = parse_volume_to_bytes(args.volume_per_client)
    elif args.volume:
        target_bytes_per_client = int(parse_volume_to_bytes(args.volume) / args.clients)

    if target_bytes_per_client is not None:
        en_index = ShardSizeIndex(KAGGLE_EN_FILE_BASE_PATH, args.cache_dir, use_cache)
        fr_index = ShardSizeIndex(KAGGLE_FR_FILE_BASE_PATH, args.cache_dir, use_cache)
        planned_rows, estimated_bytes = plan_rows_per_client(target_bytes_per_client, clients_to_plan, en_index, fr_index)
        print(f"[VOLUMEN] Objective: ~{target_bytes_per_client / 2**20:.2f} MB/client (EN + FR)")
        for c in client_ids:
            print(f"[VOLUMEN]   client {c}: {planned_rows[c]:,} rows per file (~{estimated_bytes[c] / 2**20:.2f} MB estimated)")
    else:
        rows = args.max_rows if args.max_rows is not None else config["max_rows"]
        planned_rows = [rows] * clients_to_plan
    start_row = sum(planned_rows[:client_ids[0]])
    rows_per_client = [planned_rows[c] for c in client_ids]

    if args.dry_run:
        print("[DRY-RUN] Nothing written.")
        return

    if use_cache:
        backup_existing_inputs_to_cache(args.cache_dir, config)

    clean_old_inputs(config, args.client)

    client_targets = [(c, create_client_dir(c, config)) for c in client_ids]

    download_and_distribute(KAGGLE_EN_FILE_BASE_PATH, client_targets, rows_per_client, start_row, "en", args.cache_dir, use_cache)
    download_and_distribute(KAGGLE_FR_FILE_BASE_PATH, client_targets, rows_per_client, start_row, "fr", args.cache_dir, use_cache)

    report_volumes(client_targets, target_bytes_per_client)

if __name__ == "__main__":
    main()
