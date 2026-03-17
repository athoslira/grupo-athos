import socket
import threading
import time
import uuid
from protocol import send_json, recv_json

MASTER = {
    "HOST": "10.62.206.13",
    "PORT": 5001
}

worker_id = f"worker-{uuid.uuid4().hex[:6]}"

conn = None
conn_lock = threading.Lock()
connected = False
stop_heartbeat = False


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
    global connected, stop_heartbeat

    while connected and not stop_heartbeat:
        try:
            with conn_lock:
                if conn:
                    send_json(conn, {
                        "TASK": "HEARTBEAT",
                        "WORKER_UUID": worker_id
                    })

            time.sleep(3)

        except Exception as e:
            print(f"[{worker_id}] Erro no heartbeat: {e}")
            break


def handle_connection():
    global conn, connected, stop_heartbeat

    try:
        print(f"[{worker_id}] Conectando em {MASTER['HOST']}:{MASTER['PORT']}...")

        conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        conn.connect((MASTER["HOST"], MASTER["PORT"]))

        connected = True
        stop_heartbeat = False

        print(f"[{worker_id}] Conectado ao master")

        send_json(conn, {
            "TASK": "REGISTER_WORKER",
            "WORKER_UUID": worker_id
        })

        # inicia heartbeat
        threading.Thread(target=heartbeat, daemon=True).start()

        while True:
            data = recv_json(conn)

            if not data:
                print(f"[{worker_id}] Master caiu. Encerrando worker.")
                break

            print(f"[{worker_id}] Recebido: {data}")
            task = data.get("TASK")

            if task == "NEW_JOB":
                job_id = data["JOB_ID"]
                duration = data["PAYLOAD"]["duration"]

                print(f"[{worker_id}] Executando {job_id} por {duration}s")
                time.sleep(duration)

                send_json(conn, {
                    "TASK": "JOB_RESULT",
                    "JOB_ID": job_id,
                    "WORKER_UUID": worker_id,
                    "STATUS": "DONE"
                })

    except ConnectionRefusedError:
        print(f"[{worker_id}] Master não disponível. Encerrando.")

    except Exception as e:
        print(f"[{worker_id}] Erro: {e}")

    finally:
        close_connection()
        print(f"[{worker_id}] Worker finalizado.")
        exit(0)   


if __name__ == "__main__":
    connection_thread = threading.Thread(target=handle_connection, daemon=False)
    connection_thread.start()
    connection_thread.join()