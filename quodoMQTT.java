package server;

import interfaces.Template;
// --- Imports de Modelos de Datos ---
import model.ModeloControladores;
import model.ModeloOcupacion;
import model.ModeloTarifas;
import model.ModeloTickets;
import model.ModeloPensiones;
// --- Imports de Objetos ---
import obj.DispositivoIoT;
import obj.Tarifa;
import obj.Ticket;
import obj.ContratoPension;

// --- Imports MQTT (Paho) ---
import org.eclipse.paho.client.mqttv3.*;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

// --- Imports JSON (GSON) ---
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonSyntaxException;

// --- Imports FIREBASE (NUEVO) ---
import com.google.auth.oauth2.GoogleCredentials;
import com.google.firebase.FirebaseApp;
import com.google.firebase.FirebaseOptions;
import com.google.firebase.database.DatabaseReference;
import com.google.firebase.database.FirebaseDatabase;

// --- Utilidades ---
import java.io.FileInputStream;
import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.swing.SwingUtilities;
import utils.logic.ConfigManager;

/**
 * Servidor MQTT Híbrido para Quodo Parking.
 * <p>
 * Responsabilidades:
 * 1. Gestionar comunicación IoT (ESP32) vía MQTT.
 * 2. Ejecutar lógica de negocio (Validar entradas/salidas).
 * 3. Sincronizar eventos históricos en la Nube (Firebase).
 */
public class quodoMQTT implements MqttCallback {

    // =========================================================================
    // CONSTANTES Y CONFIGURACIÓN
    // =========================================================================
    private static final String CLIENT_ID_SERVER = "quodo_backend_server";

    // Tópicos MQTT
    private static final String TOPIC_SUB_PETICIONES = "quodo/peticiones/#";
    private static final String TOPIC_SUB_SALIDA = "quodo/peticiones/salida";
    private static final String TOPIC_SUB_ESTADO = "quodo/estado/+";
    private static final String TOPIC_PUB_CONTROL_PREFIX = "quodo/control/";
    private static final String TOPIC_PUB_CONFIG = "quodo/config/";

    // Llaves Maestras y Reglas de Negocio
    private static final String KEY_PROVEEDOR = "SYSTEMQUODOPARKING22240304";
    private static final String KEY_ADMIN = "ADMINQUODOPARKING_ACCESO_VIP_2025";
    private static final long TOLERANCIA_SALIDA_MINUTOS = 15;

    // Componentes Principales
    private IMqttClient mqttClient;
    private final Gson gson = new Gson();
    
    // --- Referencias Firebase ---
    private DatabaseReference firebaseRef;
    private boolean firebaseConectado = false;

    // Modelos (Acceso a Datos)
    private final ModeloTickets modeloTickets;
    private final ModeloTarifas modeloTarifas;
    private final ModeloOcupacion modeloOcupacion;
    private final ModeloControladores modeloControladores;
    private final ModeloPensiones modeloPensiones;
    private final Template templateUI;

    public quodoMQTT(int portIgnorado, Template templateUI) {
        this.modeloTickets = new ModeloTickets();
        this.modeloTarifas = new ModeloTarifas();
        this.modeloOcupacion = new ModeloOcupacion();
        this.modeloControladores = new ModeloControladores();
        this.modeloPensiones = new ModeloPensiones();
        this.templateUI = templateUI;
        
        // Inicializamos Firebase en un hilo secundario para no frenar el arranque
        inicializarFirebase();
    }

    // =========================================================================
    // 1. GESTIÓN DE FIREBASE (NUBE)
    // =========================================================================
    
    /**
     * Conecta con Firebase usando el archivo 'firebase_key.json'.
     * Si el archivo no existe o falla la red, el sistema sigue funcionando localmente.
     */
    private void inicializarFirebase() {
        new Thread(() -> {
            try {
                // Asegúrate de que este archivo esté en la raíz de tu proyecto NetBeans
                FileInputStream serviceAccount = new FileInputStream("firebase_key.json");

                FirebaseOptions options = new FirebaseOptions.Builder()
                    .setCredentials(GoogleCredentials.fromStream(serviceAccount))
                    .setDatabaseUrl("https://quodoparking-default-rtdb.firebaseio.com") // <--- CAMBIA ESTO POR TU URL REAL
                    .build();

                if (FirebaseApp.getApps().isEmpty()) {
                    FirebaseApp.initializeApp(options);
                }
                
                firebaseRef = FirebaseDatabase.getInstance().getReference();
                firebaseConectado = true;
                System.out.println("[FIREBASE] ✅ Conectado a la nube correctamente.");

            } catch (IOException e) {
                System.err.println("[FIREBASE WARN] ⚠️ No se pudo conectar a la nube (Modo Offline activo).");
                System.err.println("Detalle: " + e.getMessage());
            }
        }).start();
    }

    /**
     * Sube un registro de auditoría a Firebase.
     * @param tipoEvento Ejemplo: "ENTRADA", "SALIDA_EXITOSA", "ACCESO_DENEGADO"
     * @param detalle Descripción humana del evento (Folio, Placa, Razón de error)
     * @param dispositivo ID del ESP32 que generó el evento (ESPE001, ESPS001)
     */
    private void registrarEventoFirebase(String tipoEvento, String detalle, String dispositivo) {
        if (!firebaseConectado || firebaseRef == null) return;

        try {
            Map<String, Object> datos = new HashMap<>();
            datos.put("timestamp", System.currentTimeMillis()); // Para ordenar
            datos.put("fecha_legible", LocalDateTime.now().toString());
            datos.put("tipo_evento", tipoEvento);
            datos.put("detalle", detalle);
            datos.put("dispositivo_id", dispositivo);

            // .push() crea una clave única basada en el tiempo
            firebaseRef.child("historial_accesos").push().setValueAsync(datos);
            
            System.out.println("[NUBE] ☁️ Dato sincronizado: " + tipoEvento);

        } catch (Exception e) {
            System.err.println("[NUBE ERROR] Fallo al subir datos: " + e.getMessage());
        }
    }

    // =========================================================================
    // 2. GESTIÓN DEL SERVIDOR MQTT
    // =========================================================================

    public void startServer() {
        System.out.println("--- INICIANDO SERVICIO MQTT ---");

        if (!ConfigManager.isIotHabilitado()) {
            System.out.println("[MQTT] Deshabilitado por configuración.");
            return;
        }

        new Thread(() -> {
            try {
                String rawIp = ConfigManager.getMqttBrokerIp();
                String mqttBrokerUrl = (rawIp != null && !rawIp.startsWith("tcp://")) ? "tcp://" + rawIp + ":1883" : rawIp;

                MemoryPersistence persistence = new MemoryPersistence();
                mqttClient = new MqttClient(mqttBrokerUrl, CLIENT_ID_SERVER, persistence);

                MqttConnectOptions connOpts = new MqttConnectOptions();
                connOpts.setCleanSession(true);
                connOpts.setAutomaticReconnect(true);

                System.out.println("[MQTT] Conectando a " + mqttBrokerUrl + "...");
                mqttClient.setCallback(this);
                mqttClient.connect(connOpts);

                // Suscripciones
                mqttClient.subscribe(TOPIC_SUB_PETICIONES, 1);
                mqttClient.subscribe(TOPIC_SUB_ESTADO, 1);
                mqttClient.subscribe(TOPIC_SUB_SALIDA, 1);

                System.out.println("[MQTT] ✅ CONEXIÓN ESTABLECIDA.");
                anunciarIpsConocidas();

            } catch (MqttException me) {
                System.err.println("[MQTT CRITICAL] Error de conexión: " + me.getMessage());
            }
        }).start();
    }

    public void stopServer() {
        if (mqttClient != null && mqttClient.isConnected()) {
            try {
                mqttClient.disconnect();
                mqttClient.close();
                System.out.println("[MQTT] Desconectado.");
            } catch (MqttException e) { e.printStackTrace(); }
        }
    }

    // =========================================================================
    // 3. CALLBACKS DE MQTT (RECEPCIÓN DE MENSAJES)
    // =========================================================================

    @Override
    public void connectionLost(Throwable cause) {
        if (!ConfigManager.isIotHabilitado()) return;
        System.err.println("[MQTT] ⚠️ Conexión perdida: " + cause.getMessage());
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) throws Exception {
        String payload = new String(message.getPayload());
        
        try {
            // Prioridad 1: Solicitudes de Salida (Escáner)
            if (topic.equals(TOPIC_SUB_SALIDA)) {
                handleSalidaRequest(payload);
                return;
            }

            // Prioridad 2: Solicitudes de Entrada y QR VIP
            if (topic.startsWith("quodo/peticiones/")) {
                if (topic.equals("quodo/peticiones/qr_prioritario")) {
                    handleQrPrioritarioRequest(payload);
                } else {
                    handlePeticionRequest(topic, payload);
                }
            } 
            // Prioridad 3: Heartbeat (Estado de dispositivos)
            else if (topic.startsWith("quodo/estado/")) {
                handleEstadoRequest(topic, payload);
            }
        } catch (Exception e) {
            System.err.println("[MSG ERROR] Error procesando payload: " + e.getMessage());
            e.printStackTrace();
        }
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken token) { }

    // =========================================================================
    // 4. LÓGICA DE NEGOCIO: SALIDA
    // =========================================================================

    private void handleSalidaRequest(String jsonPayload) {
        try {
            JsonObject requestData = JsonParser.parseString(jsonPayload).getAsJsonObject();
            String evento = requestData.has("evento") ? requestData.get("evento").getAsString() : "";
            String clienteId = requestData.has("cliente_id") ? requestData.get("cliente_id").getAsString() : "UNKNOWN";
            String topicRespuesta = TOPIC_PUB_CONTROL_PREFIX + clienteId;

            // Caso A: Botón físico presionado
            if ("SALIDA_MANUAL".equals(evento)) {
                System.out.println("[SALIDA] Apertura Manual en " + clienteId);
                registrarEventoFirebase("SALIDA_MANUAL", "Operador presionó botón físico", clienteId);
                return; // La apertura es local en el ESP32, aquí solo registramos
            }

            // Caso B: Escaneo de código de barras
            if ("SALIDA_ESCANEO".equals(evento)) {
                String codigo = requestData.get("codigo").getAsString().trim().toUpperCase();
                System.out.println("[SALIDA] Procesando código: " + codigo);
                procesarCodigoSalida(codigo, topicRespuesta, clienteId);
            }

        } catch (JsonSyntaxException e) {
            System.err.println("[SALIDA] JSON inválido: " + e.getMessage());
        }
    }

    private void procesarCodigoSalida(String codigo, String topicRespuesta, String clienteId) {
        String responsePayload;
        String firebaseDetalle = "Denegado: " + codigo; // Valor por defecto para log
        String tipoEventoLog = "SALIDA_DENEGADA";

        // 1. LLAVES MAESTRAS
        if (codigo.equals(KEY_ADMIN) || codigo.equals(KEY_PROVEEDOR)) {
            responsePayload = construirRespuestaJson("ABRIR", "Acceso STAFF");
            firebaseDetalle = "Acceso autorizado por Llave Maestra";
            tipoEventoLog = "ACCESO_ADMIN";
        }
        // 2. TICKETS (T...)
        else if (codigo.startsWith("T") && codigo.length() > 5) {
            Ticket ticket = modeloTickets.buscarCualquierTicketPorFolio(codigo);

            if (ticket != null) {
                String estado = ticket.getEstado();
                if (estado != null && estado.startsWith("PAGADO")) {
                    LocalDateTime fechaPago = ticket.getFecha_salida();
                    long min = (fechaPago != null) ? Duration.between(fechaPago, LocalDateTime.now()).toMinutes() : 999;

                    if (min <= TOLERANCIA_SALIDA_MINUTOS) {
                        responsePayload = construirRespuestaJson("ABRIR", "Buen Viaje");
                        firebaseDetalle = "Ticket " + codigo + " | Salida OK (Tiempo restante: " + (TOLERANCIA_SALIDA_MINUTOS - min) + "m)";
                        tipoEventoLog = "SALIDA_EXITOSA";
                    } else {
                        responsePayload = construirRespuestaJson("DENEGAR", "Tiempo excedido (" + min + "m)");
                        firebaseDetalle = "Ticket " + codigo + " VENCIDO por " + min + " minutos";
                    }
                } else {
                    // Validar si tiene deuda (puede ser tolerancia de entrada)
                    double deuda = modeloTickets.calcularMontoAPagar(ticket.getFolio());
                    if (deuda <= 0) {
                        responsePayload = construirRespuestaJson("ABRIR", "Salida (Tolerancia)");
                        firebaseDetalle = "Ticket " + codigo + " Salida por Tolerancia/Cortesía";
                        tipoEventoLog = "SALIDA_EXITOSA";
                    } else {
                        responsePayload = construirRespuestaJson("DENEGAR", String.format("Debe: $%.2f", deuda));
                        firebaseDetalle = "Ticket " + codigo + " SIN PAGO. Deuda: $" + deuda;
                    }
                }
            } else {
                responsePayload = construirRespuestaJson("DENEGAR", "Ticket No Existe");
                firebaseDetalle = "Intento de salida con ticket inexistente: " + codigo;
            }
        }
        // 3. PENSIONES (P...)
        else if (codigo.startsWith("P")) {
            ContratoPension contrato = modeloPensiones.buscarContratoPorFolio(codigo);
            if (contrato != null && "Activa".equalsIgnoreCase(contrato.getEstado())) {
                if (java.time.LocalDate.now().isAfter(contrato.getFecha_vencimiento())) {
                    responsePayload = construirRespuestaJson("DENEGAR", "Pension Vencida");
                    firebaseDetalle = "Pensión " + codigo + " vencida el " + contrato.getFecha_vencimiento();
                } else {
                    responsePayload = construirRespuestaJson("ABRIR", "Acceso Pension");
                    firebaseDetalle = "Acceso Pensión: " + contrato.getNombreCliente();
                    tipoEventoLog = "ACCESO_PENSION";
                }
            } else {
                responsePayload = construirRespuestaJson("DENEGAR", "Pension Invalida");
            }
        }
        // 4. DESCONOCIDO
        else {
            responsePayload = construirRespuestaJson("DENEGAR", "Codigo Invalido");
        }

        // Acciones Finales
        publishResponse(topicRespuesta, responsePayload);
        registrarEventoFirebase(tipoEventoLog, firebaseDetalle, clienteId);
        notificarUI();
    }

    // =========================================================================
    // 5. LÓGICA DE NEGOCIO: ENTRADA Y ESTADO
    // =========================================================================

    private void handlePeticionRequest(String topic, String jsonPayload) {
        JsonObject requestData = JsonParser.parseString(jsonPayload).getAsJsonObject();
        String clienteId = requestData.has("cliente_id") ? requestData.get("cliente_id").getAsString() : "UNKNOWN";
        String evento = requestData.has("evento") ? requestData.get("evento").getAsString() : "";

        if (topic.endsWith("/entrada")) {
            if ("BOTON".equals(evento) || "BOTON_PRESIONADO".equals(evento)) {
                System.out.println("[ENTRADA] Solicitud recibida: " + clienteId);
                registrarEventoFirebase("SENSOR_ENTRADA", "Vehículo detectado solicitando ticket", clienteId);
                handleEntradaRequest(clienteId, TOPIC_PUB_CONTROL_PREFIX + clienteId);
            }
        }
    }

    private void handleEstadoRequest(String topic, String jsonPayload) {
        JsonObject requestData = JsonParser.parseString(jsonPayload).getAsJsonObject();
        String clienteId = requestData.get("cliente_id").getAsString();
        String estado = requestData.get("estado").getAsString();
        String ip = requestData.has("ip") ? requestData.get("ip").getAsString() : null;

        modeloControladores.actualizarEstado(clienteId, estado, ip);

        if (ip != null && !ip.isEmpty()) {
            publishRetained(TOPIC_PUB_CONFIG + clienteId, ip);
        }
        notificarUI();
    }

    private void handleEntradaRequest(String clienteId, String topicRespuesta) {
        String responsePayload;
        try {
            // 1. Validar Cupo
            if (!modeloOcupacion.hayEspacioDisponible("Automóvil")) {
                throw new Exception("CUPO_LLENO");
            }

            // 2. Obtener Tarifa
            List<Tarifa> tarifas = modeloTarifas.getTarifasPorTipoVehiculo("Automóvil");
            Tarifa tarifaAplicable = tarifas.stream()
                    .filter(t -> "TARIFA GENERAL".equalsIgnoreCase(t.getNombreTarifa()) && t.isActivo())
                    .findFirst()
                    .orElse(tarifas.stream().filter(Tarifa::isActivo).findFirst().orElse(null));

            if (tarifaAplicable == null) throw new Exception("NO_TARIFA_DISPONIBLE");

            // 3. Crear Ticket DB
            Ticket nuevoTicket = new Ticket();
            nuevoTicket.setPlaca("N/I");
            nuevoTicket.setTipo_vehiculo("Automóvil");
            nuevoTicket.setId_tarifa(tarifaAplicable.getIdTarifa());
            nuevoTicket.setMarca_auto("EXTERNO (" + clienteId + ")");
            nuevoTicket.setFecha_entrada(LocalDateTime.now());
            nuevoTicket.setEstado("ACTIVO");

            if (modeloTickets.registrarEntrada(nuevoTicket, "ACTIVO")) {
                System.out.println("[ENTRADA] Ticket generado: " + nuevoTicket.getFolio());

                // 4. JSON para Impresora ESP32
                JsonObject responseJson = new JsonObject();
                responseJson.addProperty("accion", "IMPRIMIR_TICKET");
                responseJson.addProperty("folio", nuevoTicket.getFolio());
                responseJson.addProperty("fecha", nuevoTicket.getFechaEntradaComoString());
                responseJson.addProperty("negocio", ConfigManager.getAppProperty(ConfigManager.KEY_TICKET_NOMBRE, "Estacionamiento"));
                responseJson.addProperty("tarifa_nombre", tarifaAplicable.getNombreTarifa());
                responseJson.addProperty("costo_hora", tarifaAplicable.getMonto());
                responseJson.addProperty("deslinde", ConfigManager.getAppProperty(ConfigManager.KEY_TICKET_DESLINDE, ""));

                responsePayload = gson.toJson(responseJson);
                
                // 5. Log Nube
                registrarEventoFirebase("ENTRADA_EXITOSA", "Nuevo Ticket: " + nuevoTicket.getFolio(), clienteId);
                notificarUI();
            } else {
                throw new Exception("DB_ERROR");
            }
        } catch (Exception e) {
            String code = "SERVER_ERROR";
            String msg = "Error Interno";
            if ("CUPO_LLENO".equals(e.getMessage())) { msg = "Estacionamiento Lleno"; code = "CUPO_LLENO"; }
            
            JsonObject errorJson = new JsonObject();
            errorJson.addProperty("accion", "ERROR");
            errorJson.addProperty("code", code);
            errorJson.addProperty("message", msg);
            responsePayload = gson.toJson(errorJson);
            
            registrarEventoFirebase("ERROR_ENTRADA", "Fallo generación ticket: " + msg, clienteId);
        }
        publishResponse(topicRespuesta, responsePayload);
    }

    private void handleQrPrioritarioRequest(String qrPayload) {
        String clienteIdRespuesta = "ESPE001"; 
        String topicRespuesta = TOPIC_PUB_CONTROL_PREFIX + clienteIdRespuesta;
        String responsePayload;
        String welcomeMessage;
        String firebaseDetalle;

        try {
            if (qrPayload.equals(KEY_PROVEEDOR)) {
                welcomeMessage = "Bienvenido, Proveedor";
                firebaseDetalle = "Acceso QR Proveedor";
            } else if (qrPayload.equals(KEY_ADMIN)) {
                welcomeMessage = "Bienvenido, Admin";
                firebaseDetalle = "Acceso QR Admin";
            } else {
                ContratoPension contrato = modeloPensiones.buscarContratoPorFolio(qrPayload);
                if (contrato != null && "Activa".equals(contrato.getEstado())) {
                    welcomeMessage = "Hola, " + contrato.getNombreCliente();
                    firebaseDetalle = "Entrada Pensión: " + contrato.getNombreCliente();
                } else {
                    throw new Exception("QR_INVALIDO");
                }
            }
            JsonObject responseJson = new JsonObject();
            responseJson.addProperty("accion", "ABRIR_BIENVENIDA");
            responseJson.addProperty("mensaje", welcomeMessage);
            responsePayload = gson.toJson(responseJson);
            
            registrarEventoFirebase("ENTRADA_QR_VIP", firebaseDetalle, clienteIdRespuesta);
            
        } catch (Exception e) {
            JsonObject errorJson = new JsonObject();
            errorJson.addProperty("accion", "ERROR");
            errorJson.addProperty("message", "QR No Valido");
            responsePayload = gson.toJson(errorJson);
            registrarEventoFirebase("ERROR_QR", "Intento QR inválido: " + qrPayload, clienteIdRespuesta);
        }
        publishResponse(topicRespuesta, responsePayload);
    }

    // =========================================================================
    // UTILIDADES
    // =========================================================================

    public void publishResponse(String topic, String payload) {
        if (mqttClient != null && mqttClient.isConnected()) {
            try {
                MqttMessage message = new MqttMessage(payload.getBytes());
                message.setQos(1);
                mqttClient.publish(topic, message);
            } catch (MqttException me) {
                System.err.println("[MQTT PUB ERROR] " + me.getMessage());
            }
        }
    }

    private void publishRetained(String topic, String payload) {
        if (mqttClient != null && mqttClient.isConnected()) {
            try {
                MqttMessage message = new MqttMessage(payload.getBytes());
                message.setQos(1);
                message.setRetained(true); 
                mqttClient.publish(topic, message);
            } catch (MqttException me) { me.printStackTrace(); }
        }
    }

    private void anunciarIpsConocidas() {
        List<DispositivoIoT> devices = modeloControladores.getDispositivos();
        for (DispositivoIoT device : devices) {
            if (device.getIp_actual() != null && !device.getIp_actual().isEmpty()) {
                publishRetained(TOPIC_PUB_CONFIG + device.getCliente_id(), device.getIp_actual());
            }
        }
    }

    private String construirRespuestaJson(String accion, String mensaje) {
        JsonObject json = new JsonObject();
        json.addProperty("accion", accion);
        if (mensaje != null) json.addProperty("mensaje", mensaje);
        return gson.toJson(json);
    }

    private void notificarUI() {
        if (templateUI != null) SwingUtilities.invokeLater(templateUI::notificarCambioDeDatos);
    }
}