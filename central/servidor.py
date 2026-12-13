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
    MSG_ADMIN_RESP,
    MSG_ERROR,
    MSG_ESTADO,
    MSG_EVENTO,
    MSG_LATIDO,
    MSG_NACK,
    MSG_SUSCRIBIR,
    enviar_tcp,
    enviar_udp,
    recibir_tcp,
    recibir_udp,
)


class ServidorCentral:
    def __init__(
        self,
        host: str,
        port_tcp: int,
        port_udp: int,
        port_admin: int,
        timeout_garita: float,
        perdida_udp: float,
    ):
        self.host = host
        self.port_tcp = port_tcp
        self.port_udp = port_udp
        self.port_admin = port_admin
        self.timeout_garita = timeout_garita
        self.perdida_udp = perdida_udp

        # Candado para exclusión mutua sobre el estado compartido
        self.lock = threading.Lock()

        # Zonas: A (Docentes), B (Estudiantes), C (Visitantes)
        self.zonas = {
            "A": {"capacidad": 10, "ocupados": 0, "bloqueada": False},
            "B": {"capacidad": 15, "ocupados": 0, "bloqueada": False},
            "C": {"capacidad": 8, "ocupados": 0, "bloqueada": False},
        }

        self.vehiculos_adentro: dict[str, str] = {}
        self.historial: list[dict] = []
        self.garitas: dict[str, dict] = {}
        self.paneles_suscritos: set[tuple[str, int]] = set()
        self.seq_estado = 0

        # Socket UDP para latidos y envío push de ESTADO a paneles
        self.sock_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock_udp.bind((self.host, self.port_udp))

    def _construir_estado_udp(self) -> dict:
        self.seq_estado += 1
        libres_por_zona = {
            z: max(0, info["capacidad"] - info["ocupados"])
            for z, info in self.zonas.items()
        }
        estado_garitas = {
            g_id: ("ACTIVA" if g_info["activa"] else "INACTIVA")
            for g_id, g_info in self.garitas.items()
        }
        return {
            "tipo": MSG_ESTADO,
            "seq": self.seq_estado,
            "zonas": libres_por_zona,
            "garitas": estado_garitas,
        }

    def _notificar_paneles(self, payload: dict) -> None:
        for panel_addr in list(self.paneles_suscritos):
            if self.perdida_udp > 0 and random.random() < self.perdida_udp:
                print(f"[UDP-SIM] Paquete seq={payload['seq']} descartado hacia {panel_addr}")
                continue
            try:
                enviar_udp(self.sock_udp, payload, panel_addr)
            except OSError as e:
                print(f"[UDP-ERR] Error enviando a panel {panel_addr}: {e}")

    def procesar_evento_garita(self, msg: dict) -> dict:
        if msg.get("tipo") != MSG_EVENTO:
            return {"tipo": MSG_ERROR, "motivo": "TIPO_MENSAJE_INVALIDO"}

        garita = msg.get("garita", "DESCONOCIDA")
        zona = msg.get("zona", "").upper()
        mov = msg.get("mov", "").upper()
        placa = msg.get("placa", "").upper()
        ts = msg.get("ts", datetime.now().isoformat())

        estado_push = None

        with self.lock:
            if zona not in self.zonas:
                return {"tipo": MSG_ERROR, "motivo": f"ZONA_INEXISTENTE ({zona})"}

            info_zona = self.zonas[zona]
            libres = info_zona["capacidad"] - info_zona["ocupados"]

            if mov == "ENTRADA":
                if info_zona["bloqueada"]:
                    return {"tipo": MSG_NACK, "motivo": "ZONA_BLOQUEADA", "zona": zona, "libres": libres}
                if libres <= 0:
                    return {"tipo": MSG_NACK, "motivo": "ZONA_LLENA", "zona": zona, "libres": 0}
                if placa in self.vehiculos_adentro:
                    return {"tipo": MSG_NACK, "motivo": "VEHICULO_YA_DENTRO", "zona": zona, "libres": libres}

                info_zona["ocupados"] += 1
                self.vehiculos_adentro[placa] = zona
                libres = info_zona["capacidad"] - info_zona["ocupados"]
                self.historial.append(msg)
                estado_push = self._construir_estado_udp()
                respuesta = {"tipo": MSG_ACK, "mov": "ENTRADA", "placa": placa, "zona": zona, "libres": libres}

            elif mov == "SALIDA":
                if placa not in self.vehiculos_adentro:
                    return {"tipo": MSG_NACK, "motivo": "SALIDA_SIN_ENTRADA_PREVIA", "zona": zona, "libres": libres}
                if self.vehiculos_adentro[placa] != zona:
                    return {"tipo": MSG_NACK, "motivo": "VEHICULO_EN_OTRA_ZONA", "zona": zona, "libres": libres}

                info_zona["ocupados"] = max(0, info_zona["ocupados"] - 1)
                del self.vehiculos_adentro[placa]
                libres = info_zona["capacidad"] - info_zona["ocupados"]
                self.historial.append(msg)
                estado_push = self._construir_estado_udp()
                respuesta = {"tipo": MSG_ACK, "mov": "SALIDA", "placa": placa, "zona": zona, "libres": libres}
            else:
                return {"tipo": MSG_ERROR, "motivo": "MOVIMIENTO_INVALIDO"}

        print(f"[TCP-GARITA] {garita} | {mov} {placa} en Zona {zona} -> {respuesta['tipo']} (Libres: {respuesta['libres']})")
        if estado_push:
            self._notificar_paneles(estado_push)
        return respuesta

    def _atender_cliente_garita(self, conn: socket.socket, addr: tuple[str, int]) -> None:
        print(f"[TCP-GARITA] Nueva conexión desde {addr}")
        try:
            while True:
                mensaje = recibir_tcp(conn)
                if mensaje is None:
                    break
                respuesta = self.procesar_evento_garita(mensaje)
                enviar_tcp(conn, respuesta)
        except (ConnectionResetError, BrokenPipeError, OSError):
            pass
        finally:
            conn.close()
            print(f"[TCP-GARITA] Conexión cerrada con {addr}")

    def _escuchar_tcp_garitas(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port_tcp))
        sock.listen()
        print(f"[INFO] Servidor TCP Garitas escuchando en {self.host}:{self.port_tcp}")
        while True:
            conn, addr = sock.accept()
            hilo = threading.Thread(target=self._atender_cliente_garita, args=(conn, addr), daemon=True)
            hilo.start()

    def _escuchar_udp(self) -> None:
        print(f"[INFO] Servidor UDP (Latidos/Paneles) escuchando en {self.host}:{self.port_udp}")
        while True:
            try:
                msg, addr = recibir_udp(self.sock_udp)
                tipo = msg.get("tipo")

                if tipo == MSG_LATIDO:
                    garita_id = msg.get("garita", "DESCONOCIDA")
                    zona = msg.get("zona", "?")
                    estado_push = None
                    with self.lock:
                        previa = self.garitas.get(garita_id)
                        reactivada = previa is not None and not previa["activa"]
                        es_nueva = previa is None
                        self.garitas[garita_id] = {
                            "ultimo_latido": time.time(),
                            "activa": True,
                            "zona": zona,
                        }
                        if reactivada or es_nueva:
                            print(f"[UDP-LATIDO] Garita {garita_id} (Zona {zona}) -> ACTIVA")
                            estado_push = self._construir_estado_udp()
                    if estado_push:
                        self._notificar_paneles(estado_push)

                elif tipo == MSG_SUSCRIBIR:
                    with self.lock:
                        self.paneles_suscritos.add(addr)
                        estado_inicial = self._construir_estado_udp()
                    print(f"[UDP-PANEL] Panel suscrito desde {addr}")
                    enviar_udp(self.sock_udp, estado_inicial, addr)

            except Exception as e:
                print(f"[UDP-ERR] Error procesando datagrama: {e}")

    def _vigilar_garitas_inactivas(self) -> None:
        while True:
            time.sleep(1.0)
            ahora = time.time()
            estado_push = None
            with self.lock:
                hubo_cambio = False
                for g_id, info in self.garitas.items():
                    if info["activa"] and (ahora - info["ultimo_latido"]) > self.timeout_garita:
                        info["activa"] = False
                        hubo_cambio = True
                        print(f"[ALERTA] Garita {g_id} marcada como INACTIVA (sin latidos > {self.timeout_garita}s)")
                if hubo_cambio:
                    estado_push = self._construir_estado_udp()
            if estado_push:
                self._notificar_paneles(estado_push)

    def _procesar_comando_admin(self, msg: dict) -> dict:
        accion = msg.get("accion", "").upper()
        estado_push = None

        with self.lock:
            if accion == "CONSULTAR":
                zona = msg.get("zona")
                if zona:
                    z = zona.upper()
                    if z not in self.zonas:
                        return {"tipo": MSG_ERROR, "motivo": f"Zona {z} no existe"}
                    info = self.zonas[z]
                    datos = {
                        z: {
                            "capacidad": info["capacidad"],
                            "ocupados": info["ocupados"],
                            "libres": info["capacidad"] - info["ocupados"],
                            "estado": "BLOQUEADA" if info["bloqueada"] else "ACTIVA",
                        }
                    }
                else:
                    datos = {
                        z: {
                            "capacidad": info["capacidad"],
                            "ocupados": info["ocupados"],
                            "libres": info["capacidad"] - info["ocupados"],
                            "estado": "BLOQUEADA" if info["bloqueada"] else "ACTIVA",
                        }
                        for z, info in self.zonas.items()
                    }
                return {"tipo": MSG_ADMIN_RESP, "ok": True, "datos": datos}

            elif accion == "CAPACIDAD":
                z = msg.get("zona", "").upper()
                nueva_cap = int(msg.get("valor", -1))
                if z not in self.zonas:
                    return {"tipo": MSG_ERROR, "motivo": f"Zona {z} no existe"}
                if nueva_cap < self.zonas[z]["ocupados"]:
                    return {
                        "tipo": MSG_ERROR,
                        "motivo": f"No se puede fijar capacidad {nueva_cap} menor a ocupados actuales ({self.zonas[z]['ocupados']})",
                    }
                self.zonas[z]["capacidad"] = nueva_cap
                estado_push = self._construir_estado_udp()
                resp = {"tipo": MSG_ADMIN_RESP, "ok": True, "mensaje": f"Capacidad de Zona {z} actualizada a {nueva_cap}"}

            elif accion in ("BLOQUEAR", "DESBLOQUEAR"):
                z = msg.get("zona", "").upper()
                if z not in self.zonas:
                    return {"tipo": MSG_ERROR, "motivo": f"Zona {z} no existe"}
                self.zonas[z]["bloqueada"] = (accion == "BLOQUEAR")
                estado_txt = "BLOQUEADA" if accion == "BLOQUEAR" else "ACTIVA"
                estado_push = self._construir_estado_udp()
                resp = {"tipo": MSG_ADMIN_RESP, "ok": True, "mensaje": f"Zona {z} ahora está {estado_txt}"}

            elif accion == "HISTORIAL":
                n = int(msg.get("n", 10))
                ultimos = self.historial[-n:] if n > 0 else []
                return {"tipo": MSG_ADMIN_RESP, "ok": True, "historial": ultimos}

            else:
                return {"tipo": MSG_ERROR, "motivo": f"Comando desconocido: {accion}"}

        if estado_push:
            self._notificar_paneles(estado_push)
        return resp

    def _atender_cliente_admin(self, conn: socket.socket, addr: tuple[str, int]) -> None:
        print(f"[TCP-ADMIN] Administrador conectado desde {addr}")
        try:
            while True:
                mensaje = recibir_tcp(conn)
                if mensaje is None:
                    break
                respuesta = self._procesar_comando_admin(mensaje)
                enviar_tcp(conn, respuesta)
        except (ConnectionResetError, BrokenPipeError, OSError):
            pass
        finally:
            conn.close()
            print(f"[TCP-ADMIN] Administrador desconectado {addr}")

    def _escuchar_tcp_admin(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port_admin))
        sock.listen()
        print(f"[INFO] Servidor TCP Admin escuchando en {self.host}:{self.port_admin}")
        while True:
            conn, addr = sock.accept()
            hilo = threading.Thread(target=self._atender_cliente_admin, args=(conn, addr), daemon=True)
            hilo.start()

    def iniciar(self) -> None:
        threading.Thread(target=self._escuchar_tcp_garitas, daemon=True).start()
        threading.Thread(target=self._escuchar_udp, daemon=True).start()
        threading.Thread(target=self._vigilar_garitas_inactivas, daemon=True).start()
        threading.Thread(target=self._escuchar_tcp_admin, daemon=True).start()

        print(f"=== SERVIDOR CENTRAL PARKUPS INICIADO (Pérdida UDP simulada: {self.perdida_udp * 100:.0f}%) ===")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n[INFO] Apagando Servidor Central...")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Servidor Central de Ocupación ParkUPS")
    parser.add_argument("--host", default="0.0.0.0", help="Interfaz IP de escucha (default: 0.0.0.0)")
    parser.add_argument("--port-tcp", type=int, default=5000, help="Puerto TCP para garitas (default: 5000)")
    parser.add_argument("--port-udp", type=int, default=5001, help="Puerto UDP para latidos y paneles (default: 5001)")
    parser.add_argument("--port-admin", type=int, default=5002, help="Puerto TCP para administración (default: 5002)")
    parser.add_argument("--timeout", type=float, default=6.0, help="Segundos sin latidos para marcar garita INACTIVA")
    parser.add_argument("--perdida", type=float, default=0.0, help="Probabilidad de pérdida UDP (0.0 a 1.0)")

    args = parser.parse_args()
    servidor = ServidorCentral(
        host=args.host,
        port_tcp=args.port_tcp,
        port_udp=args.port_udp,
        port_admin=args.port_admin,
        timeout_garita=args.timeout,
        perdida_udp=args.perdida,
    )
    servidor.iniciar()
