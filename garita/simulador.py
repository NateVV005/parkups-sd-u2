import argparse
import os
import random
import socket
import sys
import threading
import time
from datetime import datetime

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from comun.protocolo import (
    MSG_ACK,
    MSG_EVENTO,
    MSG_LATIDO,
    enviar_tcp,
    enviar_udp,
    recibir_tcp,
)

PROVINCIAS_EC = ["G", "P", "A", "M", "L", "O", "E", "R", "S", "T"]


def generar_placa_ecuador() -> str:
    """Genera una placa ecuatoriana aleatoria con formato ABC-1234."""
    primera = random.choice(PROVINCIAS_EC)
    segunda = random.choice("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
    tercera = random.choice("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
    numeros = random.randint(1000, 9999)
    return f"{primera}{segunda}{tercera}-{numeros}"


class SimuladorGarita:
    def __init__(
        self,
        host: str,
        port_tcp: int,
        port_udp: int,
        garita_id: str,
        zona: str,
        tasa: float,
        intervalo_latido: float,
    ):
        self.host = host
        self.port_tcp = port_tcp
        self.port_udp = port_udp
        self.garita_id = garita_id
        self.zona = zona.upper()
        self.tasa = tasa
        self.intervalo_latido = intervalo_latido

        self.vehiculos_en_zona: list[str] = []
        self.sock_tcp: socket.socket | None = None
        self.sock_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.ejecutando = True

    def _bucle_latidos_udp(self) -> None:
        """Envía datagramas LATIDO periódicamente por UDP sin importar si el servidor responde."""
        destino_udp = (self.host, self.port_udp)
        while self.ejecutando:
            payload = {
                "tipo": MSG_LATIDO,
                "garita": self.garita_id,
                "zona": self.zona,
                "ts": datetime.now().isoformat(timespec="seconds"),
            }
            try:
                enviar_udp(self.sock_udp, payload, destino_udp)
            except OSError as e:
                print(f"[UDP-ERR] No se pudo enviar datagrama: {e}")
            time.sleep(self.intervalo_latido)

    def _conectar_tcp_con_reintentos(self, max_intentos: int = 3) -> bool:
        """Intenta conectar por TCP al servidor con espera creciente (1s, 2s, 4s...)."""
        espera = 1.0
        for intento in range(1, max_intentos + 1):
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(5.0)
                sock.connect((self.host, self.port_tcp))
                sock.settimeout(None)
                self.sock_tcp = sock
                print(f"[TCP-OK] Garita {self.garita_id} conectada a {self.host}:{self.port_tcp}")
                return True
            except OSError as e:
                print(
                    f"[TCP-REINTENTO] Intento {intento}/{max_intentos} fallido ({e}). "
                    f"Reintentando en {espera:.0f}s..."
                )
                time.sleep(espera)
                espera *= 2
        return False

    def _generar_evento(self) -> dict:
        """Decide coherentemente entre ENTRADA o SALIDA (solo sale un vehículo que ya entró)."""
        if not self.vehiculos_en_zona:
            mov = "ENTRADA"
            placa = generar_placa_ecuador()
        else:
            # 65% probabilidad de entrada, 35% de salida para tender a llenar la zona en pruebas
            if random.random() < 0.65:
                mov = "ENTRADA"
                placa = generar_placa_ecuador()
            else:
                mov = "SALIDA"
                placa = random.choice(self.vehiculos_en_zona)

        return {
            "tipo": MSG_EVENTO,
            "garita": self.garita_id,
            "zona": self.zona,
            "mov": mov,
            "placa": placa,
            "ts": datetime.now().isoformat(timespec="seconds"),
        }

    def iniciar(self) -> None:
        print(
            f"=== GARITA {self.garita_id} (Zona {self.zona}) | Tasa: {self.tasa} ev/min | "
            f"Latido UDP: {self.intervalo_latido}s ==="
        )
        # Hilo independiente para los latidos UDP
        threading.Thread(target=self._bucle_latidos_udp, daemon=True).start()

        intervalo_eventos = 60.0 / max(0.1, self.tasa)

        try:
            while self.ejecutando:
                if self.sock_tcp is None:
                    if not self._conectar_tcp_con_reintentos(max_intentos=3):
                        print("[TCP-ERROR] Servidor no disponible tras 3 intentos. Esperando 5s antes de nuevo ciclo...")
                        time.sleep(5.0)
                        continue

                evento = self._generar_evento()
                try:
                    enviar_tcp(self.sock_tcp, evento)
                    respuesta = recibir_tcp(self.sock_tcp)
                    if respuesta is None:
                        raise ConnectionResetError("El servidor cerró la conexión TCP")

                    tipo_resp = respuesta.get("tipo")
                    if tipo_resp == MSG_ACK:
                        if evento["mov"] == "ENTRADA":
                            self.vehiculos_en_zona.append(evento["placa"])
                        elif evento["mov"] == "SALIDA" and evento["placa"] in self.vehiculos_en_zona:
                            self.vehiculos_en_zona.remove(evento["placa"])
                        print(
                            f"[EVENTO] {evento['mov']} {evento['placa']} -> ACK "
                            f"(Libres Zona {self.zona}: {respuesta.get('libres')})"
                        )
                    else:
                        motivo = respuesta.get("motivo", "DESCONOCIDO")
                        print(f"[EVENTO] {evento['mov']} {evento['placa']} -> {tipo_resp} ({motivo})")

                except (ConnectionResetError, BrokenPipeError, OSError) as e:
                    print(f"[TCP-CAIDA] Se perdió la conexión con el servidor: {e}")
                    if self.sock_tcp:
                        self.sock_tcp.close()
                    self.sock_tcp = None
                    continue

                time.sleep(intervalo_eventos)

        except KeyboardInterrupt:
            print(f"\n[INFO] Cerrando Garita {self.garita_id}...")
            self.ejecutando = False
            if self.sock_tcp:
                self.sock_tcp.close()
            self.sock_udp.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Simulador de Garita ParkUPS")
    parser.add_argument("--host", default="127.0.0.1", help="IP del Servidor Central")
    parser.add_argument("--port-tcp", type=int, default=5000, help="Puerto TCP del servidor")
    parser.add_argument("--port-udp", type=int, default=5001, help="Puerto UDP del servidor")
    parser.add_argument("--garita", required=True, help="Identificador de la garita (ej. G-A1, G-B1)")
    parser.add_argument("--zona", required=True, choices=["A", "B", "C", "a", "b", "c"], help="Zona asignada (A, B o C)")
    parser.add_argument("--tasa", type=float, default=20.0, help="Eventos por minuto (default: 20)")
    parser.add_argument("--latido", type=float, default=2.0, help="Intervalo de latido UDP en segundos (default: 2.0)")

    args = parser.parse_args()
    sim = SimuladorGarita(
        host=args.host,
        port_tcp=args.port_tcp,
        port_udp=args.port_udp,
        garita_id=args.garita,
        zona=args.zona,
        tasa=args.tasa,
        intervalo_latido=args.latido,
    )
    sim.iniciar()
