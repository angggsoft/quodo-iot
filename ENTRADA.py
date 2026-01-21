# ==============================================================================
# PROYECTO: QUODO PARKING - MÓDULO DE ENTRADA
# PLATAFORMA: ESP32-S3 / MicroPython
# DESCRIPCIÓN: Sistema multitarea con uasyncio para control de acceso,
#              impresión de tickets térmica (Zebra) y streaming de video MJPEG.
# ==============================================================================

import network
import machine
from machine import Pin, UART
import time
import camera
import uasyncio as asyncio
import picoweb
import gc
import ujson
from umqtt.simple import MQTTClient

# ------------------------------------------------------------------------------
# CONFIGURACIÓN GENERAL
# ------------------------------------------------------------------------------
SSID = "Xiaomi 14 Ultra"      
PASSWORD = "123456789"                   

MQTT_BROKER = "10.210.10.162"   
CLIENT_ID = b"ESPE001"

# Mapeo de GPIOs
BTN_ENTRADA_PIN = 41    
BTN_MANUAL_PIN  = 42        
RELAY_UP_PIN    = 47
RELAY_DOWN_PIN  = 48
SENSOR_IR_PIN   = 2    # Sensor de seguridad/presencia
BUZZER_PIN      = 40            

# Interfaz Impresora (Zebra KR403)
ZEBRA_TX   = 21  
ZEBRA_RX   = 14
ZEBRA_BAUD = 9600

# ------------------------------------------------------------------------------
# RECURSOS ESTÁTICOS (ZPL)
# ------------------------------------------------------------------------------
# Plantilla base del logotipo en formato Zebra Programming Language
LOGO_ZPL = """
^FO138,20^GFA,11476,11476,38,,:::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::hT03FFC,hT07FFE,::::::::::::::gV0FFEU07FFEL03FF8,N01FFCgI07IFEO03FF807FFEK03JF8,M01JF80FFE01FFEJ03FFCJ03KF8M01IFE07FFEK0KFE,M07JFE1IF01IFJ03FFEJ07KFEM07JF87FFEJ03LF8,M0LF1IF03IFJ07FFEI01MFL01KFE7FFEJ0MFC,L03LF9IF03IFJ07FFEI03MFCK03OFEI01MFE,L07PF01IFJ07FFEI0NFEK07OFEI03NF8,L0QF01IFJ07FFE001OFK0PFEI0OFC,K01QF01IFJ07FFE003OF8I01PFE001OFC,K03QF01IFJ07FFE003OFCI03PFE001OFE,K07QF01IFJ07FFE007OFEI07PFE003PF,K07QF01IFJ07FFE00PFEI07PFE007PF8,K0RF01IFJ07FFE00QFI0QFE00QF8,J01JFE01KF01IFJ07FFE01JFC01JF800JFE03JFE00JFE07JFC,J01JF8007JF01IFJ07FFE01JFI0JF801JF800JFE01JFI0JFC,J03JFI01JF01IFJ07FFE03IFEI03IFC01IFEI03IFE03IFEI07IFE,J03IFEJ0JF01IFJ07FFE03IFCI01IFC03IFCI01IFE03IFCI03IFE,J03IFCJ0JF01IFJ07FFE07IF8I01IFC03IF8I01IFE03IF8I01IFE,J07IF8J07IF01IFJ07FFE07IFK0IFE07IFK0IFE07IFK0JF,J07IF8J03IF01IFJ07FFE07IFK07FFE07IFK07FFE07IFK07IF,J07IFK03IF01IFJ07FFE07FFEK07FFE07FFEK07FFE07FFEK07IF,J07IFK03IF01IFJ07FFE0IFEK07FFE07FFEK03FFE0IFEK07IF,J07FFEK01IF01IFJ07FFE0IFEK03IF0IFEK03FFE0IFCK03IF,J0IFEK01IF01IFJ07FFE0IFCK03IF0IFCK03FFE0IFCK03IF,::J0IFEK01IF01IFJ07FFE0IFCK03IF0IFCK03FFE1IFCK03IF,::J0JFK03IF01IFJ07FFE0IFEK03IF0IFEK07FFE1IFEK03IF,J07IFK03IF01IFJ07FFE07FFEK07FFE0IFEK07FFE0IFEK07IF,J07IFK03IF01IFJ07FFE07FFEK07FFE0IFEK07FFE0IFEK07FFE,J07IF8J07IF01IF8I07FFE07IFK07FFE0JFK0IFE0JFK0IFE,J07IFCJ0JF01IF8I07FFE07IFK0IFE0JFJ01IFE0JF8J0IFE,J03IFCJ0JF01IF8I07FFE03IF8I01IFC07IF8I01IFE0JFCI01IFC,J03IFEI01JF01IFCI0IFE03IFCI01IFC07IFCI03IFE07IFEI03IFC,J03JF8007JF01IFC001IFE01IFEI03IFC07IFEI0JFE07JFI0JFC,J01JFE01KF01JF003IFE01JFI0JF803JF801JFE07JFC03JF8,J01RF01JFC0JFE00JFC03JF803KF9KFE03QF8,K0RF01PFE00QF001QFE03QF,K0RF00PFE007OFE001QFE01PFE,K07QF00PFE003OFEI0QFE01PFE,K03QF007OFE001OFCI07PFE00PFC,K01QF007OFE001OF8I03PFE007OF8,L0QF003OFEI0OFJ01PFE003OF,L07PF001OFEI03MFEK0PFE001NFE,L03LFBIFI0LF3FFEI01MF8K07KFE7FFEI0NFC,L01LF1IFI07JFE7FFEJ0MFL03KFC7FFEI07MF,M07JFC1IFI03JFC3FFEJ03KFCM0KF07FFCI03LFE,M01JF01IFJ0JF03FFCK0KFN03IFC03FFCI01LF8,N03FF801IFJ01FF8P01IF8O07FFP07JFE,S01IFhL07IF,S01IFhM03C,S01IF,:::::::::::S01FFE,,:::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::^FS
"""

# VARIABLES DE ESTADO
client = None
PLUMA_ESTADO = "CERRADA"
CICLO_AUTOMATICO_ACTIVO = False 
wlan = network.WLAN(network.STA_IF) 

# Objetos Hardware (Inicializados posteriormente)
btn_entrada = None
btn_manual = None
sensor_ir = None
r_up = None
r_down = None
uart_zebra = None
buzzer = None

# ------------------------------------------------------------------------------
# INICIALIZACIÓN DE HARDWARE
# ------------------------------------------------------------------------------
def init_camera():
    """Configuración del sensor de cámara con parámetros optimizados para estabilidad."""
    print("Iniciando Cámara (Configuración Estable)...")
    try:
        try: camera.deinit()
        except: pass
        time.sleep(0.1)
        
        # Configuración específica para buffer PSRAM
        camera.init(0, format=camera.JPEG, framesize=camera.FRAME_VGA,
                      xclk_freq=camera.XCLK_10MHz, # Frecuencia reducida para evitar artefactos
                      sioc=5, siod=4, xclk=15, pclk=13, vsync=6, href=7,
                      d0=11, d1=9, d2=8, d3=10, d4=12, d5=18, d6=17, d7=16,
                      reset=-1, pwdn=-1, fb_location=camera.PSRAM)
        
        camera.flip(0)
        camera.mirror(0)
        camera.quality(12) 
        time.sleep(1)
        
        # Verificación de captura
        buf = camera.capture()
        if isinstance(buf, bytes):
            print(f"Cámara OK ({len(buf)} bytes)")
            del buf
            gc.collect()
        else:
            print("Advertencia: Cámara devolvió datos nulos en init")

    except Exception as e:
        print(f"Error Init Cámara: {e}")
        time.sleep(2)
        machine.reset() 

def init_perifericos():
    """Configuración de pines de entrada/salida y comunicación Serial."""
    global btn_entrada, btn_manual, sensor_ir, r_up, r_down, uart_zebra, buzzer
    print("Configurando Periféricos...")
    try:
        uart_zebra = UART(1, baudrate=ZEBRA_BAUD, tx=ZEBRA_TX, rx=ZEBRA_RX)
        
        btn_entrada = Pin(BTN_ENTRADA_PIN, Pin.IN, Pin.PULL_UP)
        btn_manual  = Pin(BTN_MANUAL_PIN, Pin.IN, Pin.PULL_UP)
        sensor_ir   = Pin(SENSOR_IR_PIN, Pin.IN, Pin.PULL_UP) 
        r_up        = Pin(RELAY_UP_PIN, Pin.OUT, value=1)
        r_down      = Pin(RELAY_DOWN_PIN, Pin.OUT, value=1)
        buzzer      = Pin(BUZZER_PIN, Pin.OUT, value=0)
        print("GPIOs Configurados")
    except Exception as e:
        print(f"Error GPIO: {e}")

# ------------------------------------------------------------------------------
# FUNCIONES ASÍNCRONAS (UASYNCIO)
# ------------------------------------------------------------------------------
async def sonar_buzzer(veces=1, duracion=0.1, pausa=0.1):
    """Genera patrones de sonido sin bloquear el loop principal."""
    if not buzzer: return
    try:
        for _ in range(veces):
            buzzer.value(1); await asyncio.sleep(duracion)
            buzzer.value(0); await asyncio.sleep(pausa)
    except: pass

def reportar_estado_online():
    """Publica telemetría básica al broker MQTT."""
    global client
    if client:
        try:
            ip = wlan.ifconfig()[0]
            msg = ujson.dumps({
                "cliente_id": "ESPE001",
                "estado": "Online",
                "ip": ip,
                "memoria": gc.mem_free()
            })
            client.publish(b"quodo/estado/ESPE001", msg)
        except: pass

# ------------------------------------------------------------------------------
# GESTIÓN DE IMPRESIÓN (ZPL)
# ------------------------------------------------------------------------------
def generar_zpl_ticket(data):
    """Construye la cadena de comandos ZPL dinámica para la impresora."""
    negocio = data.get("negocio", "Estacionamiento")
    direccion = data.get("direccion", "")
    telefono = data.get("telefono", "")
    fecha = data.get("fecha", "")
    folio = data.get("folio", "0000")
    tarifa = data.get("tarifa_nombre", "General")
    costo = str(data.get("costo_hora", "0"))
    deslinde = data.get("deslinde", "")[:120]

    zpl = "^XA^MMC^PW580"
    zpl += LOGO_ZPL 
    base_y = 350
    # Comandos de texto y posicionamiento
    zpl += f"^FO0,{base_y}^A0N,45,45^FB580,1,0,C^FD{negocio}^FS"
    zpl += f"^FO0,{base_y+50}^A0N,25,25^FB580,1,0,C^FD{direccion}^FS"
    if telefono: zpl += f"^FO0,{base_y+80}^A0N,25,25^FB580,1,0,C^FDTel: {telefono}^FS"
    zpl += f"^FO10,{base_y+115}^GB560,3,3^FS" 
    zpl += f"^FO20,{base_y+135}^A0N,30,30^FDEntrada:^FS"
    zpl += f"^FO200,{base_y+135}^A0N,30,30^FD{fecha}^FS"
    zpl += f"^FO20,{base_y+175}^A0N,30,30^FDTarifa:^FS"
    zpl += f"^FO200,{base_y+175}^A0N,30,30^FD{tarifa} (${costo}/h)^FS"
    # Código de barras
    zpl += f"^FO110,{base_y+230}^BY3,3,100^BCN,100,Y,N,N^FD{folio}^FS"
    zpl += f"^FO10,{base_y+360}^GB560,3,3^FS"
    zpl += f"^FO10,{base_y+380}^A0N,20,20^FB560,4,5,C^FD{deslinde}^FS"
    zpl += "^XZ"
    return zpl

async def imprimir_ticket_async(data):
    """Envía datos a la impresora por chunks para no bloquear la red."""
    if uart_zebra:
        try:
            gc.collect()
            print(f"Imprimiendo Folio: {data.get('folio')}...")
            zpl_completo = generar_zpl_ticket(data).encode('utf-8')
            total = len(zpl_completo)
            chunk = 128
            enviado = 0
            while enviado < total:
                uart_zebra.write(zpl_completo[enviado:enviado+chunk])
                enviado += chunk
                await asyncio.sleep(0.02) # Yield para mantener MQTT vivo
            print("Ticket enviado correctamente")
        except: pass

# ------------------------------------------------------------------------------
# LÓGICA DE CONTROL (BARRERA)
# ------------------------------------------------------------------------------
async def abrir_y_cerrar_pluma_async():
    """
    Controla el ciclo completo de la barrera (Subir -> Esperar -> Bajar)
    con monitoreo de seguridad por sensor IR.
    """
    global PLUMA_ESTADO, CICLO_AUTOMATICO_ACTIVO
    
    # Prevención de ejecución concurrente
    if CICLO_AUTOMATICO_ACTIVO:
        print("Ciclo ocupado, ignorando comando.")
        return
        
    CICLO_AUTOMATICO_ACTIVO = True
    print(f"Iniciando ciclo de apertura. Estado previo: {PLUMA_ESTADO}")
    
    # 1. Apertura
    asyncio.create_task(sonar_buzzer(1, 0.5))
    r_up.value(0)       # Activar relé UP
    await asyncio.sleep(0.5) 
    r_up.value(1)       # Desactivar relé UP
    PLUMA_ESTADO = "ABIERTA"
    
    # 2. Tiempo de espera de paso
    print("Esperando tránsito (5s)...")
    for _ in range(50): # 50 iteraciones de 100ms
        # Aquí se puede implementar lógica de reinicio de contador con sensor IR
        await asyncio.sleep(0.1)

    # 3. Cierre controlado
    print("Iniciando descenso...")
    r_down.value(0)
    
    tiempo_bajada = 30 # Ajustable según velocidad del motor
    for _ in range(tiempo_bajada): 
        # SEGURIDAD IR: Si se detecta obstáculo durante la bajada
        if sensor_ir.value() == 0: 
            print("OBSTRUCCIÓN DETECTADA - REABRIENDO")
            r_down.value(1) # Detener bajada
            await asyncio.sleep(0.2)
            r_up.value(0)   # Reabrir
            await asyncio.sleep(0.5)
            r_up.value(1)
            CICLO_AUTOMATICO_ACTIVO = False 
            return 
        await asyncio.sleep(0.1)
    
    r_down.value(1) 
    
    # 4. Finalización
    PLUMA_ESTADO = "CERRADA"
    CICLO_AUTOMATICO_ACTIVO = False
    print("Ciclo finalizado. Barrera Cerrada.")

def mqtt_cb(topic, msg):
    """Router de comandos MQTT recibidos."""
    try:
        data = ujson.loads(msg)
        accion = data.get("accion", "")
        print(f"Comando MQTT: {accion}")
        
        if accion == "IMPRIMIR_TICKET":
            asyncio.create_task(sonar_buzzer(2, 0.08, 0.08))
            asyncio.create_task(imprimir_ticket_async(data))
            asyncio.create_task(abrir_y_cerrar_pluma_async())
        elif accion == "ABRIR":
            asyncio.create_task(abrir_y_cerrar_pluma_async())
    except: pass

# ------------------------------------------------------------------------------
# LOOP DEL SISTEMA (ASICIO)
# ------------------------------------------------------------------------------
async def loop_sistema():
    """Tarea principal de gestión de red y eventos."""
    print("Iniciando Loop Sistema...")
    global client
    ultimo_reporte = 0
    
    wlan.active(True)
    if not wlan.isconnected(): wlan.connect(SSID, PASSWORD)
    
    while True:
        gc.collect()
        
        # Reconexión WiFi automática
        if not wlan.isconnected():
            try: wlan.connect(SSID, PASSWORD)
            except: pass
        
        # Gestión de conexión MQTT
        if wlan.isconnected():
            if not client:
                try:
                    client = MQTTClient(CLIENT_ID, MQTT_BROKER, keepalive=30)
                    client.set_callback(mqtt_cb)
                    client.connect()
                    client.subscribe(b"quodo/control/ESPE001")
                    print("MQTT Conectado")
                    reportar_estado_online()
                except: await asyncio.sleep(2)
            else:
                try:
                    client.check_msg()
                    # Heartbeat periódico
                    if (time.time() - ultimo_reporte) > 15:
                        reportar_estado_online(); ultimo_reporte = time.time()
                except: client = None

        # Monitoreo Botón de Entrada (Solicitud de Ticket)
        if btn_entrada and btn_entrada.value() == 1:
            print("Botón presionado")
            if client: 
                try: client.publish(b"quodo/peticiones/entrada", b'{"evento":"BOTON","cliente_id":"ESPE001"}')
                except: pass
            asyncio.create_task(sonar_buzzer(1, 0.1))
            while btn_entrada.value() == 1: await asyncio.sleep(0.1)
            
        await asyncio.sleep(0.05) # Yield crítico para permitir streaming de video

# ------------------------------------------------------------------------------
# SERVIDOR WEB Y VIDEO STREAMING
# ------------------------------------------------------------------------------
app = picoweb.WebApp(__name__)

@app.route("/")
def index(req, resp):
    yield from picoweb.start_response(resp)
    yield from resp.awrite("""<html><body><h1>Camara Quodo</h1><img src="/video"/></body></html>""")

def frame_generator():
    """Generador de frames MJPEG con gestión estricta de memoria."""
    buf = camera.capture()
    if buf: 
        yield (b'--frame\r\nContent-Type: image/jpeg\r\n\r\n' + buf + b'\r\n')
    del buf 
    gc.collect() # Liberación inmediata

@app.route("/video")
def video(req, resp):
    """Ruta de streaming de video multipart."""
    yield from picoweb.start_response(resp, content_type="multipart/x-mixed-replace; boundary=frame")
    print("Cliente de video conectado")
    
    while True:
        try:
            for chunk in frame_generator():
                yield from resp.awrite(chunk)
            
            # Pausa obligatoria para multitasking (WiFi/MQTT)
            await asyncio.sleep(0.05) 
            
        except Exception as e:
            print("Cliente de video desconectado")
            break

def run():
    init_camera()
    init_perifericos()
    loop = asyncio.get_event_loop()
    loop.create_task(loop_sistema())
    try: app.run(debug=True, host="0.0.0.0", port=80)
    except: machine.reset()

if __name__ == "__main__":
    run()