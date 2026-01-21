# ==============================================================================
# PROYECTO: QUODO PARKING - MÓDULO DE SALIDA
# PLATAFORMA: ESP32 / MicroPython
# DESCRIPCIÓN: Controlador de barrera de salida, interfaz UI (ST7789) y 
#              lectura de tickets vía escáner UART.
# ==============================================================================

import network
import ujson
import machine
from machine import Pin, SPI, UART
import time
import st7789
import vga1_8x16 as font_small
from umqtt.simple import MQTTClient

# ------------------------------------------------------------------------------
# CONFIGURACIÓN DE RED Y COMUNICACIÓN
# ------------------------------------------------------------------------------
WIFI_SSID = "Internet"
WIFI_PASS = "987ABBA789"

MQTT_BROKER = "192.168.0.105"
MQTT_PORT = 1883
CLIENT_ID = b"ESPS001" 

TOPIC_PUB_PETICION = b"quodo/peticiones/salida" 
TOPIC_SUB_CONTROL  = b"quodo/control/ESPS001"

client = None  # Instancia global del cliente MQTT

# ------------------------------------------------------------------------------
# MAPA DE PINES (HARDWARE)
# ------------------------------------------------------------------------------
# Escáner de Códigos (GM65)
PIN_RX_SCANNER = 26 
PIN_TX_SCANNER = 27 
BAUD_RATE = 9600

# Pantalla TFT ST7789 (SPI)
PIN_SCK  = 18
PIN_MOSI = 19
PIN_RST  = 23
PIN_DC   = 21
PIN_CS   = 5
PIN_BL   = 22 

# Actuadores de Barrera
RELAY_UP_PIN    = 13
RELAY_DOWN_PIN  = 14
BUTTON_PIN      = 32

# Lógica de Relés
RELAY_ON  = 0
RELAY_OFF = 1
PULSE_DURATION = 500  # Tiempo de activación en ms

# ------------------------------------------------------------------------------
# INTERFAZ GRÁFICA (UI)
# ------------------------------------------------------------------------------
# Dimensiones físicas y lógicas del display
PHYSICAL_WIDTH  = 170  
PHYSICAL_HEIGHT = 320
ROTATION        = 1         
LOGICAL_WIDTH   = 320
LOGICAL_HEIGHT  = 170

# Recursos Gráficos
LOGO_WIDTH  = 128
LOGO_HEIGHT = 40
CHECK_WIDTH = 142
CHECK_HEIGHT = 142
ERROR_X_WIDTH = 137
ERROR_X_HEIGHT = 137

# Paleta de Colores
COLOR_BG = st7789.WHITE 
COLOR_FG = st7789.BLACK
COLOR_BLUE_DOT = 0x053F 
DOT_SIZE = 15

# ------------------------------------------------------------------------------
# ESTADO DEL SISTEMA
# ------------------------------------------------------------------------------
uart_scanner = None
wlan = network.WLAN(network.STA_IF)
tft = None
barrier_status = "Cerrada"
auto_close_timer = None
last_ping = time.ticks_ms()

# ------------------------------------------------------------------------------
# INICIALIZACIÓN DE HARDWARE
# ------------------------------------------------------------------------------
try:
    # Configuración de GPIOs
    relay_up = Pin(RELAY_UP_PIN, Pin.OUT, value=RELAY_OFF)
    relay_down = Pin(RELAY_DOWN_PIN, Pin.OUT, value=RELAY_OFF)
    button = Pin(BUTTON_PIN, Pin.IN, Pin.PULL_UP)
    
    # Inicialización UART para Escáner
    print("Iniciando Escáner UART2...")
    uart_scanner = UART(2, baudrate=BAUD_RATE, tx=PIN_TX_SCANNER, rx=PIN_RX_SCANNER, timeout=100)
    
except Exception as e:
    print(f"Fallo crítico en hardware base: {e}")

# ------------------------------------------------------------------------------
# CONTROLADORES DE PANTALLA
# ------------------------------------------------------------------------------
def send_pulse(relay):
    """Envía un pulso seco al relé especificado para activar la barrera."""
    try:
        relay.value(RELAY_ON)
        time.sleep_ms(PULSE_DURATION)
        relay.value(RELAY_OFF)
    except Exception as e:
        print(f"Error actuador: {e}")

def setup_display():
    """Inicializa el driver ST7789 sobre bus SPI."""
    try:
        spi = SPI(2, baudrate=40000000, polarity=1, phase=1, 
                  sck=Pin(PIN_SCK), mosi=Pin(PIN_MOSI))
        
        display = st7789.ST7789(
            spi, PHYSICAL_WIDTH, PHYSICAL_HEIGHT,
            reset=Pin(PIN_RST, Pin.OUT),
            cs=Pin(PIN_CS, Pin.OUT),
            dc=Pin(PIN_DC, Pin.OUT),
            rotation=ROTATION
        )
        display.init()
        display.fill(COLOR_BG)
        return display
    except Exception as e:
        print(f"Error Pantalla: {e}")
        return None

def draw_barrier_status():
    """Indicador visual (punto) del estado lógico de la barrera."""
    global barrier_status
    if not tft: return
    radius = DOT_SIZE // 2
    center_x = (LOGICAL_WIDTH - DOT_SIZE - 10) + radius
    center_y = (LOGICAL_HEIGHT - DOT_SIZE - 10) + radius
    try:
        color = COLOR_BLUE_DOT if barrier_status == "Abierta" else COLOR_BG
        tft.fill_circle(center_x, center_y, radius, color)
    except Exception as e:
        print(f"Error UI Estado: {e}")

def tft_show_status(line1, line2="", line3="", color=COLOR_FG):
    """Renderiza mensajes de estado genéricos en pantalla."""
    if tft:
        try:
            tft.fill(COLOR_BG)
            tft.text(font_small, line1, 10, 30, color, COLOR_BG)
            tft.text(font_small, line2, 10, 60, color, COLOR_BG)
            tft.text(font_small, line3, 10, 90, color, COLOR_BG)
            draw_barrier_status()
        except Exception as e:
            print(f"[Error TFT] {e}")

def tft_show_welcome():
    """Pantalla principal de espera (Idle)."""
    if tft:
        try:
            tft.fill(COLOR_BG)
            x_logo = (LOGICAL_WIDTH - LOGO_WIDTH) // 2
            y_logo = (LOGICAL_HEIGHT - LOGO_HEIGHT) // 2
            
            try:
                tft.png('Imagen.png', x_logo, y_logo)
            except:
                tft.text(font_small, "CONTROL SALIDA", 10, 10, COLOR_FG, COLOR_BG)

            texto_instruccion = "Escanee Ticket"
            x_text = (LOGICAL_WIDTH - (len(texto_instruccion) * 8)) // 2 
            y_text = y_logo + LOGO_HEIGHT + 10
            
            tft.text(font_small, texto_instruccion, x_text, y_text, COLOR_FG, COLOR_BG)
            draw_barrier_status()
        except Exception as e:
            print(f"Error UI Welcome: {e}")

def tft_show_checkmark():
    """Feedback visual de acceso permitido."""
    if tft:
        try:
            tft.fill(COLOR_BG)
            x_check = (LOGICAL_WIDTH - CHECK_WIDTH) // 2
            y_check = (LOGICAL_HEIGHT - CHECK_HEIGHT) // 2
            tft.jpg('check.jpg', x_check, y_check)
        except Exception as e:
            tft_show_status("BUEN VIAJE", "SALIDA OK", color=st7789.GREEN)

def tft_show_error_x():
    """Feedback visual de acceso denegado."""
    if tft:
        try:
            tft.fill(COLOR_BG)
            x_err = (LOGICAL_WIDTH - ERROR_X_WIDTH) // 2
            y_err = (LOGICAL_HEIGHT - ERROR_X_HEIGHT) // 2
            tft.png('x.png', x_err, y_err)
        except Exception as e:
            tft_show_status("ACCESO", "DENEGADO", color=st7789.RED)

# ------------------------------------------------------------------------------
# GESTIÓN DE RED
# ------------------------------------------------------------------------------
def connect_wifi():
    """Establece conexión con la red WLAN."""
    wlan.active(True)
    if not wlan.isconnected():
        tft_show_status("Conectando WiFi", WIFI_SSID[:20], "...")
        print(f"Conectando a {WIFI_SSID}...")
        wlan.connect(WIFI_SSID, WIFI_PASS)
        retry = 0
        while not wlan.isconnected() and retry < 15:
            time.sleep(1)
            retry += 1
    
    if wlan.isconnected():
        ip = wlan.ifconfig()[0]
        tft_show_status("WiFi OK", "IP asignada:", ip)
        time.sleep(1)
        return True
    return False

def mqtt_callback(topic, msg):
    """Procesamiento de mensajes entrantes desde el servidor."""
    global barrier_status, auto_close_timer
    print(f"Payload MQTT: {msg}")
    
    try:
        data = ujson.loads(msg)
        accion = data.get("accion")
        
        # Caso 1: Autorización de Salida
        if accion == "ABRIR" or accion == "SUBIR_MANUAL":
            tft_show_checkmark()
            send_pulse(relay_up)
            barrier_status = "Abierta"
            # Timer para cierre automático (seguridad)
            auto_close_timer = time.ticks_add(time.ticks_ms(), 5000)
            
        # Caso 2: Rechazo de Salida
        elif accion == "DENEGAR":
            razon = data.get("mensaje", "Ticket invalido")
            tft_show_error_x()
            time.sleep(2) 
            tft_show_status("SALIDA DENEGADA:", razon[:20], razon[20:40], color=st7789.RED)
            time.sleep(3)
            tft_show_welcome()
            
    except Exception as e:
        print(f"Error parsing JSON: {e}")

def connect_mqtt():
    """Inicializa la conexión con el broker MQTT."""
    global client
    try:
        client = MQTTClient(CLIENT_ID, MQTT_BROKER, port=MQTT_PORT)
        client.set_callback(mqtt_callback)
        client.connect()
        client.subscribe(TOPIC_SUB_CONTROL)
        print("Sesión MQTT Iniciada")
        return True
    except Exception as e:
        print(f"Fallo conexión MQTT: {e}")
        return False

# ------------------------------------------------------------------------------
# LOOP PRINCIPAL
# ------------------------------------------------------------------------------
tft = setup_display()
connect_wifi()
connect_mqtt()

tft_show_welcome()
print("SISTEMA DE SALIDA OPERATIVO (ID: ESPS001)")

while True:
    try:
        # 1. Verificación de conectividad (Watchdog de red)
        if not wlan.isconnected(): 
            tft_show_status("WiFi Perdido", "Reconectando...")
            connect_wifi()
            tft_show_welcome()
        
        if client:
            try:
                client.check_msg()
                # Heartbeat cada 10s
                if time.ticks_diff(time.ticks_ms(), last_ping) > 10000:
                    client.ping()
                    last_ping = time.ticks_ms()
            except:
                print("Reconectando MQTT...")
                connect_mqtt()
        
        # 2. Lectura de periférico (Escáner)
        if uart_scanner.any():
            time.sleep(0.05) # Buffer debounce
            raw = uart_scanner.read()
            if raw:
                codigo = raw.decode('utf-8').strip()
                if codigo:
                    print(f"Código detectado: {codigo}")
                    tft_show_status("Procesando...", codigo, color=st7789.BLUE)
                    
                    # Solicitud de validación al backend
                    msg = ujson.dumps({
                        "evento": "SALIDA_ESCANEO",
                        "codigo": codigo,
                        "cliente_id": CLIENT_ID.decode()
                    })
                    if client: client.publish(TOPIC_PUB_PETICION, msg)
                    
                    time.sleep(1) # Delay anti-spam
        
        # 3. Intervención Manual (Botón físico)
        if button.value() == 0:
            print("Activación manual detectada")
            tft_show_checkmark()
            
            # Registro de evento en servidor
            msg_manual = ujson.dumps({
                "evento": "SALIDA_MANUAL",
                "cliente_id": CLIENT_ID.decode()
            })
            if client: client.publish(TOPIC_PUB_PETICION, msg_manual)
            
            # Apertura local inmediata
            send_pulse(relay_up)
            barrier_status = "Abierta"
            auto_close_timer = time.ticks_add(time.ticks_ms(), 5000)
            
            while button.value() == 0: time.sleep(0.1)
        
        # 4. Gestión de temporizadores (Auto-Cierre)
        if auto_close_timer and time.ticks_diff(time.ticks_ms(), auto_close_timer) >= 0:
            print("Ejecutando auto-cierre de barrera")
            send_pulse(relay_down)
            barrier_status = "Cerrada"
            auto_close_timer = None
            tft_show_welcome()
            
        time.sleep(0.01)
        
    except Exception as e:
        print(f"Excepción en Loop Principal: {e}")
        time.sleep(1)