import argparse
import os
import socket
import sys

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from comun.protocolo import (
    MSG_ADMIN,
    MSG_ADMIN_RESP,
    enviar_tcp,
    recibir_tcp,
)


class ClienteAdmin:
    def __init__(self, host: str, port_admin: int):
        self.host = host
        self.port_admin = port_admin
        self.sock: socket.socket | None = None

    def conectar(self) -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.connect((self.host, self.port_admin))
        print(f"=== CONSOLA DE ADMINISTRACIÓN PARKUPS ({self.host}:{self.port_admin}) ===")
        self._mostrar_ayuda()

    def _mostrar_ayuda(self) -> None:
        print("\nComandos disponibles:")
        print("  CONSULTAR [zona]      -> Ver capacidad, ocupados y libres (ej: CONSULTAR o CONSULTAR B)")
        print("  CAPACIDAD <zona> <n>  -> Cambiar capacidad de una zona (ej: CAPACIDAD C 12)")
        print("  BLOQUEAR <zona>       -> Bloquea entradas en la zona (ej: BLOQUEAR C)")
        print("  DESBLOQUEAR <zona>    -> Habilita entradas en la zona (ej: DESBLOQUEAR C)")
        print("  HISTORIAL <n>         -> Muestra los últimos n eventos (ej: HISTORIAL 5)")
        print("  SALIR                 -> Cerrar consola administrativa\n")

    def _parsear_comando(self, linea: str) -> dict | None:
        partes = linea.strip().split()
        if not partes:
            return None

        cmd = partes[0].upper()

        if cmd == "CONSULTAR":
            zona = partes[1].upper() if len(partes) > 1 else None
            return {"tipo": MSG_ADMIN, "accion": "CONSULTAR", "zona": zona}

        elif cmd == "CAPACIDAD":
            if len(partes) != 3 or not partes[2].isdigit():
                print("[USO] CAPACIDAD <zona> <numero_entero>")
                return None
            return {"tipo": MSG_ADMIN, "accion": "CAPACIDAD", "zona": partes[1].upper(), "valor": int(partes[2])}

        elif cmd in ("BLOQUEAR", "DESBLOQUEAR"):
            if len(partes) != 2:
                print(f"[USO] {cmd} <zona>")
                return None
            return {"tipo": MSG_ADMIN, "accion": cmd, "zona": partes[1].upper()}

        elif cmd == "HISTORIAL":
            n = int(partes[1]) if (len(partes) > 1 and partes[1].isdigit()) else 10
            return {"tipo": MSG_ADMIN, "accion": "HISTORIAL", "n": n}

        else:
            print(f"[ERROR] Comando no reconocido: '{cmd}'. Escribe AYUDA para ver opciones.")
            return None

    def _imprimir_respuesta(self, resp: dict) -> None:
        if resp.get("tipo") == MSG_ADMIN_RESP and resp.get("ok"):
            if "datos" in resp:
                print("\n--- ESTADO DE ZONAS ---")
                for z, info in sorted(resp["datos"].items()):
                    print(
                        f"  Zona {z}: Capacidad={info['capacidad']} | Ocupados={info['ocupados']} | "
                        f"Libres={info['libres']} | Estado={info['estado']}"
                    )
                print("-----------------------\n")
            elif "historial" in resp:
                eventos = resp["historial"]
                print(f"\n--- ÚLTIMOS {len(eventos)} EVENTOS ---")
                if not eventos:
                    print("  (Sin eventos registrados)")
                for ev in eventos:
                    print(
                        f"  [{ev.get('ts')}] {ev.get('garita')} | {ev.get('mov')} "
                        f"Placa={ev.get('placa')} Zona={ev.get('zona')}"
                    )
                print("-------------------------\n")
            elif "mensaje" in resp:
                print(f"[OK] {resp['mensaje']}\n")
        else:
            print(f"[RECHAZADO] {resp.get('motivo', 'Error desconocido')}\n")

    def iniciar(self) -> None:
        try:
            self.conectar()
        except OSError as e:
            print(f"[ERROR] No se pudo conectar al puerto de administración: {e}")
            return

        try:
            while True:
                linea = input("admin@parkups> ").strip()
                if not linea:
                    continue
                if linea.upper() in ("SALIR", "EXIT", "QUIT"):
                    break
                if linea.upper() in ("AYUDA", "HELP"):
                    self._mostrar_ayuda()
                    continue

                payload = self._parsear_comando(linea)
                if payload is None:
                    continue

                enviar_tcp(self.sock, payload)
                respuesta = recibir_tcp(self.sock)
                if respuesta is None:
                    print("[ERROR] El servidor cerró la conexión.")
                    break
                self._imprimir_respuesta(respuesta)

        except KeyboardInterrupt:
            print("\nCerrando consola...")
        finally:
            if self.sock:
                self.sock.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Cliente de Administración ParkUPS (TCP)")
    parser.add_argument("--host", default="127.0.0.1", help="IP del Servidor Central")
    parser.add_argument("--port-admin", type=int, default=5002, help="Puerto TCP de administración")

    args = parser.parse_args()
    admin = ClienteAdmin(host=args.host, port_admin=args.port_admin)
    admin.iniciar()
