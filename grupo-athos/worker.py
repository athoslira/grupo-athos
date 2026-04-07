import socket
import threading
import time
import uuid
import shutil
from protocol import send_json, recv_json

MASTER = {
    "HOST": "10.62.206.212",
    "PORT": 5001
}

worker_id = f"worker-{uuid.uuid4().hex[:6]}"

conn = None
conn_lock = threading.Lock()
connected = False
stop_heartbeat = False
is_master = False

# ── Heartbeat failure tracking ──────────────────────────────────────────────
heartbeat_ack = threading.Event()
HEARTBEAT_FAILURE_THRESHOLD = 4

# ── Election state ───────────────────────────────────────────────────────────
peers = []        # [{"ID": str, "HOST": str, "ELECTION_PORT": int}]
peers_lock = threading.Lock()
election_in_progress = False
election_lock = threading.Lock()

# ── Election server ──────────────────────────────────────────────────────────
election_port = None


def get_free_disk():
    return shutil.disk_usage('/').free


# ────────────────────────────── Election Server ──────────────────────────────

def start_election_server():
    global election_port

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(('', 0))
    election_port = srv.getsockname()[1]
    srv.listen(10)

    print(f"[{worker_id}] Servidor de eleição na porta {election_port}")

    while True:
        try:
            c, _ = srv.accept()
            threading.Thread(target=_handle_election_conn, args=(c,), daemon=True).start()
        except Exception as e:
            print(f"[{worker_id}] Erro no servidor de eleição: {e}")
            break


def _handle_election_conn(c):
    try:
        data = recv_json(c)
        if data and data.get("TASK") == "ELECTION_REQUEST":
            send_json(c, {
                "TASK": "ELECTION_RESPONSE",
                "WORKER_UUID": worker_id,
                "FREE_DISK": get_free_disk()
            })
    except:
        pass
    finally:
        try:
            c.close()
        except:
            pass


# ────────────────────────────── Election Logic ───────────────────────────────

def start_election():
    global election_in_progress, is_master

    with election_lock:
        if election_in_progress:
            return
        election_in_progress = True

    my_disk = get_free_disk()
    print(f"\n[{worker_id}] ===== ELEIÇÃO INICIADA =====")
    print(f"[{worker_id}] Meu espaço livre: {my_disk / (1024**3):.2f} GB")

    candidates = [{"ID": worker_id, "FREE_DISK": my_disk, "HOST": None}]

    with peers_lock:
        current_peers = list(peers)

    for peer in current_peers:
        try:
            c = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            c.settimeout(3)
            c.connect((peer["HOST"], peer["ELECTION_PORT"]))
            send_json(c, {
                "TASK": "ELECTION_REQUEST",
                "WORKER_UUID": worker_id,
                "FREE_DISK": my_disk
            })
            resp = recv_json(c)
            c.close()

            if resp and resp.get("TASK") == "ELECTION_RESPONSE":
                free = resp["FREE_DISK"]
                print(f"[{worker_id}] Peer {peer['ID']}: {free / (1024**3):.2f} GB livres")
                candidates.append({
                    "ID": peer["ID"],
                    "FREE_DISK": free,
                    "HOST": peer["HOST"]
                })
        except Exception as e:
            print(f"[{worker_id}] Peer {peer['ID']} não respondeu: {e}")

    # Winner = highest free disk; tie-break = largest worker ID (deterministic)
    winner = max(candidates, key=lambda x: (x["FREE_DISK"], x["ID"]))

    print(f"[{worker_id}] ELEITO: {winner['ID']} ({winner['FREE_DISK'] / (1024**3):.2f} GB livres)")
    print(f"[{worker_id}] ===== FIM DA ELEIÇÃO =====\n")

    with election_lock:
        election_in_progress = False

    if winner["ID"] == worker_id:
        is_master = True
        become_master()
    else:
        MASTER["HOST"] = winner["HOST"]
        print(f"[{worker_id}] Aguardando novo master iniciar em {MASTER['HOST']}...")
        # Main loop will retry handle_connection() after election_in_progress is cleared


# ─────────────────────────── Embedded Master Logic ───────────────────────────

_m_workers = {}
_m_workers_lock = threading.Lock()
_m_worker_info = {}    # wid -> {"HOST": str, "ELECTION_PORT": int}
_m_worker_info_lock = threading.Lock()
_m_job_queue = []
_m_queue_lock = threading.Lock()
_m_job_counter = 0


def become_master():
    print(f"[{worker_id}] Iniciando como MASTER na porta {MASTER['PORT']}...")
    threading.Thread(target=_master_server, daemon=True).start()
    threading.Thread(target=_master_distribute, daemon=True).start()
    threading.Thread(target=_master_simulate, daemon=True).start()


def _master_broadcast_peers():
    with _m_worker_info_lock:
        peer_list = [
            {"ID": wid, "HOST": info["HOST"], "ELECTION_PORT": info["ELECTION_PORT"]}
            for wid, info in _m_worker_info.items()
        ]

    with _m_workers_lock:
        conns = list(_m_workers.values())

    for c in conns:
        try:
            send_json(c, {"TASK": "PEER_LIST", "PEERS": peer_list})
        except:
            pass


def _master_remove(c):
    remove_id = None

    with _m_workers_lock:
        for wid, wc in _m_workers.items():
            if wc == c:
                remove_id = wid
                break
        if remove_id:
            del _m_workers[remove_id]

    if remove_id:
        with _m_worker_info_lock:
            _m_worker_info.pop(remove_id, None)
        _master_broadcast_peers()
        print(f"[MASTER:{worker_id}] Worker removido: {remove_id}")


def _master_client(c, addr):
    print(f"[MASTER:{worker_id}] Nova conexão de {addr}")

    try:
        while True:
            data = recv_json(c)
            if not data:
                break

            task = data.get("TASK")

            if task == "REGISTER_WORKER":
                wid = data["WORKER_UUID"]
                ep = data.get("ELECTION_PORT")

                with _m_workers_lock:
                    _m_workers[wid] = c

                with _m_worker_info_lock:
                    _m_worker_info[wid] = {"HOST": addr[0], "ELECTION_PORT": ep}

                print(f"[MASTER:{worker_id}] Worker registrado: {wid} ({addr[0]}:{ep})")
                _master_broadcast_peers()

            elif task == "JOB_RESULT":
                print(f"[MASTER:{worker_id}] Job concluído: {data['JOB_ID']} por {data['WORKER_UUID']}")

            elif task == "HEARTBEAT":
                send_json(c, {"TASK": "HEARTBEAT", "RESPONSE": "ALIVE"})

            elif task == "NEW_JOB":
                with _m_queue_lock:
                    _m_job_queue.append(data)

    except Exception as e:
        print(f"[MASTER:{worker_id}] Erro em client handler: {e}")

    finally:
        _master_remove(c)
        try:
            c.close()
        except:
            pass


def _master_server():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(('0.0.0.0', MASTER["PORT"]))
    srv.listen()

    print(f"[MASTER:{worker_id}] Escutando em 0.0.0.0:{MASTER['PORT']}")

    while True:
        try:
            c, addr = srv.accept()
            threading.Thread(target=_master_client, args=(c, addr), daemon=True).start()
        except Exception as e:
            print(f"[MASTER:{worker_id}] Erro no servidor: {e}")
            break


def _master_distribute():
    while True:
        try:
            with _m_queue_lock:
                has_jobs = bool(_m_job_queue)
            with _m_workers_lock:
                has_workers = bool(_m_workers)

            if has_jobs and has_workers:
                with _m_queue_lock:
                    if not _m_job_queue:
                        time.sleep(1)
                        continue
                    job = _m_job_queue.pop(0)

                with _m_workers_lock:
                    if not _m_workers:
                        with _m_queue_lock:
                            _m_job_queue.insert(0, job)
                        time.sleep(1)
                        continue
                    wid, wconn = next(iter(_m_workers.items()))

                print(f"[MASTER:{worker_id}] Enviando {job['JOB_ID']} para {wid}")
                send_json(wconn, job)

            time.sleep(1)

        except Exception as e:
            print(f"[MASTER:{worker_id}] Erro em distribute: {e}")
            time.sleep(1)


def _master_simulate():
    global _m_job_counter

    while True:
        try:
            job = {
                "TASK": "NEW_JOB",
                "JOB_ID": f"job-{_m_job_counter}",
                "PAYLOAD": {"duration": 5}
            }
            with _m_queue_lock:
                _m_job_queue.append(job)
            print(f"[MASTER:{worker_id}] Novo job: {job['JOB_ID']}")
            _m_job_counter += 1
            time.sleep(2)

        except Exception as e:
            print(f"[MASTER:{worker_id}] Erro em simulate: {e}")
            time.sleep(1)


# ─────────────────────────────── Worker Logic ────────────────────────────────

def close_connection():
    global conn, connected, stop_heartbeat

    stop_heartbeat = True
    connected = False

    with conn_lock:
        if conn:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except:
                pass
            try:
                conn.close()
            except:
                pass
            conn = None

    print(f"[{worker_id}] Conexão encerrada")


def heartbeat():
    """Send heartbeat every 3 s. After HEARTBEAT_FAILURE_THRESHOLD consecutive
    failures (no ACK or send error), trigger leader election."""
    global connected, stop_heartbeat

    consecutive_failures = 0

    while connected and not stop_heartbeat:
        heartbeat_ack.clear()
        sent = False

        try:
            with conn_lock:
                if conn:
                    send_json(conn, {"TASK": "HEARTBEAT", "WORKER_UUID": worker_id})
                    sent = True
        except Exception as e:
            print(f"[{worker_id}] Erro ao enviar heartbeat: {e}")

        if sent:
            # Wait up to 5 s for the ALIVE acknowledgement
            acked = heartbeat_ack.wait(timeout=5)
            if acked:
                consecutive_failures = 0
            else:
                consecutive_failures += 1
                print(f"[{worker_id}] Sem resposta do master "
                      f"({consecutive_failures}/{HEARTBEAT_FAILURE_THRESHOLD})")
        else:
            consecutive_failures += 1
            print(f"[{worker_id}] Falha de conexão no heartbeat "
                  f"({consecutive_failures}/{HEARTBEAT_FAILURE_THRESHOLD})")

        if consecutive_failures >= HEARTBEAT_FAILURE_THRESHOLD:
            print(f"[{worker_id}] Master inativo após {consecutive_failures} falhas! "
                  f"Iniciando eleição...")
            connected = False
            close_connection()
            threading.Thread(target=start_election, daemon=True).start()
            return

        time.sleep(3)


def execute_job(job_id, duration):
    print(f"[{worker_id}] Executando {job_id} por {duration}s")
    time.sleep(duration)
    try:
        with conn_lock:
            if conn:
                send_json(conn, {
                    "TASK": "JOB_RESULT",
                    "JOB_ID": job_id,
                    "WORKER_UUID": worker_id,
                    "STATUS": "DONE"
                })
    except Exception as e:
        print(f"[{worker_id}] Erro ao enviar resultado de {job_id}: {e}")


def handle_connection():
    global conn, connected, stop_heartbeat

    was_connected = False   # True once we successfully connected this session

    try:
        print(f"[{worker_id}] Conectando em {MASTER['HOST']}:{MASTER['PORT']}...")

        c = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        c.settimeout(10)
        c.connect((MASTER["HOST"], MASTER["PORT"]))
        c.settimeout(None)

        with conn_lock:
            conn = c

        connected = True
        was_connected = True
        stop_heartbeat = False

        print(f"[{worker_id}] Conectado ao master")

        send_json(conn, {
            "TASK": "REGISTER_WORKER",
            "WORKER_UUID": worker_id,
            "ELECTION_PORT": election_port
        })

        threading.Thread(target=heartbeat, daemon=True).start()

        while True:
            data = recv_json(conn)

            if not data:
                print(f"[{worker_id}] Conexão com master perdida.")
                break

            task = data.get("TASK")

            if task == "HEARTBEAT":
                # Signal heartbeat thread that master is alive
                if data.get("RESPONSE") == "ALIVE":
                    heartbeat_ack.set()

            elif task == "PEER_LIST":
                with peers_lock:
                    peers.clear()
                    # Exclude self so we don't contact ourselves during election
                    peers.extend(
                        p for p in data.get("PEERS", []) if p["ID"] != worker_id
                    )
                print(f"[{worker_id}] Peers: {[p['ID'] for p in peers]}")

            elif task == "NEW_JOB":
                job_id = data["JOB_ID"]
                duration = data["PAYLOAD"]["duration"]
                threading.Thread(
                    target=execute_job,
                    args=(job_id, duration),
                    daemon=True
                ).start()

    except ConnectionRefusedError:
        print(f"[{worker_id}] Master não disponível em {MASTER['HOST']}:{MASTER['PORT']}")

    except Exception as e:
        print(f"[{worker_id}] Erro: {e}")

    finally:
        if not is_master:
            with peers_lock:
                has_peers = bool(peers)
            close_connection()
            # Dispara eleição sempre que o master está inacessível e há peers conhecidos.
            # Isso cobre tanto a queda abrupta (was_connected=True) quanto o caso em
            # que este worker nunca chegou a conectar ao master atual (was_connected=False)
            # mas outros workers já conhecem sua existência via PEER_LIST.
            if has_peers and not election_in_progress:
                if was_connected:
                    print(f"[{worker_id}] Master caiu. Disparando eleição...")
                else:
                    print(f"[{worker_id}] Master inacessível e peers conhecidos. Disparando eleição...")
                threading.Thread(target=start_election, daemon=True).start()


if __name__ == "__main__":
    # Start election server and wait until the OS assigns a port
    threading.Thread(target=start_election_server, daemon=True).start()
    while election_port is None:
        time.sleep(0.05)

    # Main connection loop – retries after disconnection or election
    while not is_master:
        handle_connection()

        if not is_master:
            # Wait for any running election to finish before reconnecting
            while election_in_progress:
                time.sleep(0.5)

            if not is_master:
                print(f"[{worker_id}] Reconectando em 5 segundos...")
                time.sleep(5)

    # This worker is now the master – keep process alive
    while True:
        time.sleep(10)
