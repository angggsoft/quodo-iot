# ==============================================================================
# PROYECTO: QUODO PARKING - MÓDULO VISION COMPUTACIONAL
# MÓDULO: DETECTOR QR / PUENTE DE VIDEO
# DESCRIPCIÓN: Servicio de escritorio para procesamiento de video remoto.
#              Consume stream MJPEG del ESP32, detecta códigos QR/Barra
#              y retransmite la data al backend vía MQTT para validación.
# DEPENDENCIAS: opencv-python, paho-mqtt, pyzbar, numpy
# ==============================================================================

import cv2
import time
import paho.mqtt.client as mqtt
import json
import socket
from pyzbar.pyzbar import decode
import numpy as np

# ------------------------------------------------------------------------------
# CONFIGURACIÓN DEL NODO
# ------------------------------------------------------------------------------
# Identificador del nodo de hardware objetivo (Debe coincidir con la configuración del ESP32)
TARGET_DEVICE_ID = "ESPE001" 

# Dirección del Broker MQTT. "AUTO" resuelve la IP de la interfaz de red local.
MQTT_BROKER_IP = "AUTO" 
MQTT_PORT = 1883

# Definición de Tópicos MQTT
# Suscripción: Escucha la dirección IP dinámica reportada por el ESP32
TOPIC_CONFIG_IP = f"quodo/config/{TARGET_DEVICE_ID}"      
# Publicación: Envío de payloads decodificados al backend Java
TOPIC_ENTRADA_VIP = "quodo/peticiones/qr_prioritario"    

# Parámetros de Visión
COOLDOWN = 3.0  # Tiempo de espera (segundos) entre lecturas duplicadas para evitar spam

# Variables de Estado Global
current_camera_url = None
client = None
ultimo_qr = ""
tiempo_ultimo_envio = 0
broker_address = ""

# ------------------------------------------------------------------------------
# UTILIDADES DE RED
# ------------------------------------------------------------------------------
def get_local_ip():
    """
    Resuelve la dirección IP local del host para la conexión al Broker.
    Utiliza una conexión UDP sin estado a DNS público para determinar la interfaz activa.
    """
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        local_ip = s.getsockname()[0]
        s.close()
        return local_ip
    except Exception:
        # Fallback a localhost si no hay red externa
        return "127.0.0.1"

# ------------------------------------------------------------------------------
# GESTIÓN DE EVENTOS MQTT
# ------------------------------------------------------------------------------
def on_connect(client, userdata, flags, rc):
    """Callback de conexión exitosa al Broker."""
    if rc == 0:
        print(f"[SYSTEM] Conectado al Broker MQTT en {broker_address}")
        # Suscripción inmediata para descubrir la IP de la cámara
        client.subscribe(TOPIC_CONFIG_IP)
        print(f"[SYSTEM] Escuchando configuración de cámara en: {TOPIC_CONFIG_IP}")
    else:
        print(f"[ERROR] Fallo de conexión MQTT. Código: {rc}")

def on_message(client, userdata, msg):
    """
    Procesamiento de mensajes de configuración.
    Actualiza la URL del stream de video si el ESP32 reporta una nueva IP.
    """
    global current_camera_url
    try:
        payload = msg.payload.decode('utf-8')
        
        # Extracción de IP (soporta JSON o texto plano)
        nueva_ip = payload
        if "{" in payload:
            try:
                data = json.loads(payload)
                if "ip" in data: nueva_ip = data["ip"]
            except: pass 
            
        print(f"[CONFIG] Nuevo reporte de IP del dispositivo: {nueva_ip}")
        
        # Construcción de la ruta MJPEG estándar del firmware ESP32
        nueva_url = f"http://{nueva_ip}:80/video"
        
        # Actualización de estado solo si hay cambios
        if current_camera_url != nueva_url:
            current_camera_url = nueva_url
            print(f"[CONFIG] Endpoint de video actualizado: {current_camera_url}")
            
    except Exception as e:
        print(f"[ERROR] Procesando mensaje MQTT: {e}")

# ------------------------------------------------------------------------------
# MOTOR PRINCIPAL DE VISIÓN
# ------------------------------------------------------------------------------
def run_detector():
    """
    Ejecuta el bucle principal de procesamiento de video.
    Gestiona la conexión MQTT, la captura de frames OpenCV y la decodificación Pyzbar.
    """
    global client, current_camera_url, ultimo_qr, tiempo_ultimo_envio, broker_address

    # 1. Resolución de Dirección del Broker
    if MQTT_BROKER_IP == "AUTO":
        broker_address = get_local_ip()
        print(f"[INIT] IP Local detectada (Broker): {broker_address}")
    else:
        broker_address = MQTT_BROKER_IP

    # 2. Inicialización del Cliente MQTT
    client = mqtt.Client(client_id="Quodo_QR_Detector_PC")
    client.on_connect = on_connect
    client.on_message = on_message
    
    try:
        print(f"[INIT] Iniciando conexión MQTT a {broker_address}...")
        client.connect(broker_address, MQTT_PORT, 60)
        client.loop_start() # Ejecución en hilo de fondo
    except Exception as e:
        print(f"[CRITICAL] No se pudo conectar al Broker MQTT en {broker_address}")
        print(f"Detalle: {e}")
        return

    cap = None
    
    print("--- SISTEMA DE VISIÓN QUODO INICIADO ---")
    print("Estado: Esperando handshake del dispositivo remoto...")

    while True:
        # A. Estado de Espera: No hay IP de cámara conocida
        if current_camera_url is None:
            # Renderizado de UI de espera
            blank_screen = np.zeros((480, 640, 3), dtype=np.uint8)
            texto = f"Esperando ESP32 ({TARGET_DEVICE_ID})..."
            cv2.putText(blank_screen, texto, (50, 240), cv2.FONT_HERSHEY_SIMPLEX, 0.8, (255, 255, 255), 2)
            cv2.imshow("Quodo Parking - QR Scanner", blank_screen)
            if cv2.waitKey(100) & 0xFF == ord('q'): break
            continue

        # B. Gestión de Conexión de Video
        if cap is None or not cap.isOpened():
            print(f"[VIDEO] Conectando stream: {current_camera_url}")
            cap = cv2.VideoCapture(current_camera_url)
            
            if not cap.isOpened():
                err_screen = np.zeros((480, 640, 3), dtype=np.uint8)
                cv2.putText(err_screen, "CONECTANDO VIDEO...", (150, 240), cv2.FONT_HERSHEY_SIMPLEX, 1, (0, 165, 255), 2)
                cv2.imshow("Quodo Parking - QR Scanner", err_screen)
                cv2.waitKey(500)
                continue
            else:
                print("[VIDEO] Stream establecido correctamente.")

        # C. Captura de Frame
        ret, frame = cap.read()
        if not ret:
            print("[VIDEO] Señal perdida. Intentando reconexión...")
            cap.release()
            cap = None 
            time.sleep(1)
            continue

        # D. Procesamiento de Imagen (Detección de Códigos)
        try:
            decoded_objects = decode(frame)
            for obj in decoded_objects:
                data = obj.data.decode('utf-8')
                (x, y, w, h) = obj.rect
                
                # Renderizado de Bounding Box
                cv2.rectangle(frame, (x, y), (x + w, y + h), (0, 255, 0), 2)

                # Lógica de Cooldown y Publicación
                ahora = time.time()
                if data != ultimo_qr or (ahora - tiempo_ultimo_envio) > COOLDOWN:
                    print(f"[QR DETECTADO] Payload: {data} -> Enviando al Backend")
                    
                    # Publicación MQTT
                    client.publish(TOPIC_ENTRADA_VIP, data)
                    
                    # Feedback Visual
                    cv2.putText(frame, "ENVIADO", (x, y - 10), cv2.FONT_HERSHEY_SIMPLEX, 0.9, (0, 255, 0), 2)
                    ultimo_qr = data
                    tiempo_ultimo_envio = ahora
                else:
                    cv2.putText(frame, "PROCESADO", (x, y - 10), cv2.FONT_HERSHEY_SIMPLEX, 0.9, (0, 255, 255), 2)

        except Exception as e:
            print(f"[ERROR FRAME] {e}")

        # E. Actualización de UI
        cv2.imshow("Quodo Parking - QR Scanner", frame)
        if cv2.waitKey(1) & 0xFF == ord('q'):
            break

    # Limpieza de recursos al salir
    if cap: cap.release()
    cv2.destroyAllWindows()
    client.loop_stop()
    print("Sistema finalizado correctamente.")

if __name__ == "__main__":
    run_detector()