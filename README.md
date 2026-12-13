# ParkUPS -- Entregable 2: Comunicacion entre Procesos con Sockets TCP y UDP

Prototipo de sistema distribuido para el monitoreo y control de plazas de parqueadero en la Universidad Politecnica Salesiana (Sede Guayaquil), desarrollado en Python 3.10+ utilizando exclusivamente la biblioteca estandar (socket, threading, struct, json, argparse).

## 1. Arquitectura y Prontocolos

El sistema implementa una arquitectura cliente-servidor hibrida sobre red IP:

- G4rita -> Servidor Central (Eventos de acceso): TCP (Puerto 5000) - Entrega fiable, orden FIFO y confirmacion ACK/NACK.
- Consola Admin <-> Servidor Central (Gestion remota): TCP (Puerto 5002) - Consulta, capacidad, bloqueo e historial.
- Garita -> Servidor Central (Latidos/Heartbeats): UD@ (Puerto 5001) - Senal periodica cada 2.0 s.
- Servidor Central -> Paneles (Difusion de estado): UDP (Puerto 5001) - Difusion push en tiempo real con numero de secuencia (seq).

## 2. Estructura del Proyecto

- comun/protocolo.py: Framing TCP (4B big-endian) y envio/recepcion UDP JSON.
- central/servidor.py: Servidor concurrente TCP/UDP, Lock de estado y watchdog de garitas.
- garita/simulador.py: Simulador de garita (eventos TCP + latidos UD@ + reintentos).
- panel/pantalla.py: Panel de ocupacion en tiempo real con metricas de secuencia UDP.
- admin/consola.py: Cliente CLI administrativo sobre TCP.

## 3. Instrucciones de Ejecucion

1. Servidor Central:
   python central/servidor.py --host 0.0.0.0 --port-tcp 5000 --port-udp 5001 --port-admin 5002 --perdida 0.0

2. Panel de Ocupacion:
   python panel/pantalla.py --host 127.0.0.1 --port-udp 5001 --panel PANEL-1

3. Nodos Garita:
   python garita/simulador.py --host 127.0.0.1 --garita G-A1 --zona A --tasa 12
   python garita/simulador.py --host 127.0.0.1 --garita G-B1 --zona B --tasa 15
   python garita/simulador.py --host 127.0.0.1 --garita G-C1 --zona C --tasa 40

4. Consola de Administracion:
   python admin/consola.py --host 127.0.0.1 --port-admin 5002

## 4. Autor

- Estudiante: Nathan Stalyn Vivas Villagomez
- Asignatura: Sistemas Distribuidos (E-CT-ICO-160)
- Institucion: Universidad Politecnica Salesiana - Sede Guayaquil
