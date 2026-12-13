import argparse
import os
import socket
import sys
from datetime import datetime

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from comun.protocolo import MSG_ESTADO, MSG_SUSCRIBIR, enviar_udp, recibir_udp


class PanelOcupacion:
    def __init__(self, host: str, port_udp: int, panel_id: str):
        self.host = host
        self.port_udp = port_udp
        self.panel_id = panel_id

        self.sock_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock_udp.settimeout(3.0)

        # Métricas de secuencia UDP (C5)
        self.ultimo_seq = 0
        self.recibidos = 0
        self.perdidos = 0
        self.descartados_atrasados = 0

    def _limpiar_pantalla(self) -> None:
        os.system("cls" if os.name == "nt" else "clear")

    def _renderizar(self, estado: dict) -> None:
        self._limpiar_pantalla()
        ahora = datetime.now().strftime("%H:%M:%S")
        zonas = estado.get("zonas", {})
        garitas = estado.get("garitas", {})

        print("======================================================")
        print(f"   PANEL DE OCUPACIÓN PARKUPS [{self.panel_id}] - {ahora}")
        print("======================================================")
        print("  ESPACIOS LIBRES POR ZONA:")
        print(f"    * Zona A (Docentes/Admin) : {zonas.get('A', 0)} libres")
        print(f"    * Zona B (Estudiantes)    : {zonas.get('B', 0)} libres")
        print(f"    * Zona C (Visitantes)     : {zonas.get('C', 0)} libres")
        print("------------------------------------------------------")
        print("  ESTADO DE GARITAS:")
        if not garitas:
            print("    (Ninguna garita reportada aún)")
        else:
            for g_id, est in sorted(garitas.items()):
                indicador = "[OK]" if est == "ACTIVA" else "[!!]"
                print(f"    {indicador} {g_id:<10} -> {est}")
        print("------------------------------------------------------")
        print("  MÉTRICAS DE RED UDP (C5):")
        print(
            f"    Seq actual: {self.ultimo_seq} | Recibidos: {self.recibidos} | "
            f"Perdidos: {self.perdidos} | Atrasados descartados: {self.descartados_atrasados}"
        )
        print("======================================================")
        print("  (Presiona Ctrl+C para cerrar el panel)")

    def iniciar(self) -> None:
        destino = (self.host, self.port_udp)
        payload_suscripcion = {"tipo": MSG_SUSCRIBIR, "panel": self.panel_id}

        print(f"[INFO] Suscribiendo {self.panel_id} al servidor UDP {self.host}:{self.port_udp}...")
        enviar_udp(self.sock_udp, payload_suscripcion, destino)

        try:
            while True:
                try:
                    msg, _ = recibir_udp(self.sock_udp)
                except socket.timeout:
                    # Reenvía suscripción silenciosamente por si el primer datagrama UDP se perdió
                    enviar_udp(self.sock_udp, payload_suscripcion, destino)
                    continue

                if msg.get("tipo") != MSG_ESTADO:
                    continue

                seq = int(msg.get("seq", 0))

                if self.ultimo_seq == 0:
                    # Primer paquete recibido
                    self.ultimo_seq = seq
                    self.recibidos += 1
                    self._renderizar(msg)
                elif seq > self.ultimo_seq:
                    # Paquete válido más reciente; verificar si hubo salto (pérdida en red)
                    salto = seq - self.ultimo_seq - 1
                    if salto > 0:
                        self.perdidos += salto
                    self.ultimo_seq = seq
                    self.recibidos += 1
                    self._renderizar(msg)
                else:
                    # seq <= self.ultimo_seq: llegó duplicado o desordenado/atrasado -> descartar
                    self.descartados_atrasados += 1

        except KeyboardInterrupt:
            print(f"\n[INFO] Panel {self.panel_id} cerrado.")
            self.sock_udp.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Panel de Ocupación en Tiempo Real ParkUPS (UDP)")
    parser.add_argument("--host", default="127.0.0.1", help="IP del Servidor Central")
    parser.add_argument("--port-udp", type=int, default=5001, help="Puerto UDP del servidor")
    parser.add_argument("--panel", default="PANEL-1", help="Nombre identificador del panel")

    args = parser.parse_args()
    panel = PanelOcupacion(host=args.host, port_udp=args.port_udp, panel_id=args.panel)
    panel.iniciar()
