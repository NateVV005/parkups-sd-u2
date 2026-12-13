import json
import socket
import struct

# Constantes con los tipos de mensajes del protocolo ParkUPS (C1)
MSG_EVENTO = "EVENTO"
MSG_ACK = "ACK"
MSG_NACK = "NACK"
MSG_ERROR = "ERROR"
MSG_LATIDO = "LATIDO"
MSG_SUSCRIBIR = "SUSCRIBIR"
MSG_ESTADO = "ESTADO"
MSG_ADMIN = "ADMIN"
MSG_ADMIN_RESP = "ADMIN_RESP"

# '!I' = Network (Big-Endian) Unsigned Int de 4 bytes
HEADER_FORMAT = "!I"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)


def enviar_tcp(sock: socket.socket, payload: dict) -> None:
    """Convierte un diccionario a JSON, le pega su tamaño (4 bytes) adelante y lo envía por TCP."""
    datos_json = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    encabezado = struct.pack(HEADER_FORMAT, len(datos_json))
    sock.sendall(encabezado + datos_json)


def _recibir_exacto(sock: socket.socket, num_bytes: int) -> bytes | None:
    """Lee del socket TCP hasta completar exactamente 'num_bytes'."""
    buffer = bytearray()
    while len(buffer) < num_bytes:
        fragmento = sock.recv(num_bytes - len(buffer))
        if not fragmento:
            return None  # El otro extremo cerró la conexión
        buffer.extend(fragmento)
    return bytes(buffer)


def recibir_tcp(sock: socket.socket) -> dict | None:
    """Lee primero los 4 bytes de longitud y luego el JSON exacto desde TCP."""
    encabezado = _recibir_exacto(sock, HEADER_SIZE)
    if encabezado is None:
        return None
    (longitud,) = struct.unpack(HEADER_FORMAT, encabezado)
    datos_json = _recibir_exacto(sock, longitud)
    if datos_json is None:
        return None
    return json.loads(datos_json.decode("utf-8"))


def enviar_udp(sock: socket.socket, payload: dict, destino: tuple[str, int]) -> None:
    """Envía un diccionario como datagrama JSON por UDP."""
    datos_json = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    sock.sendto(datos_json, destino)


def recibir_udp(sock: socket.socket, buffer_size: int = 4096) -> tuple[dict, tuple[str, int]]:
    """Recibe un datagrama UDP completo y lo convierte de JSON a diccionario."""
    datos, direccion = sock.recvfrom(buffer_size)
    mensaje = json.loads(datos.decode("utf-8"))
    return mensaje, direccion
