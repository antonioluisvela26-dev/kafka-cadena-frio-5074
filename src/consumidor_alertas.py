import json
import os

from kafka import KafkaConsumer

# 1. Configuración de rutas y creación automática de la carpeta de evidencias
RUTA_DIR_EVIDENCIAS = "evidencias"
RUTA_LOG_ALERTAS = os.path.join(RUTA_DIR_EVIDENCIAS, "alertas_detectadas.log")
os.makedirs(RUTA_DIR_EVIDENCIAS, exist_ok=True)

TOPIC = "telemetria-frio"
GROUP_ID = "grupo-alertas-frio"

# 2. Inicialización del Consumidor Kafka
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=["localhost:9092"],
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

print(f"Consumidor iniciado | Topic: '{TOPIC}' | Grupo: '{GROUP_ID}'")
print("Esperando mensajes (pulsa Ctrl+C para detener)...\n")

try:
    # 3. Apertura del fichero de log en modo append ('a') con codificación UTF-8
    with open(RUTA_LOG_ALERTAS, mode="a", encoding="utf-8") as fichero_log:
        for mensaje in consumer:
            particion = mensaje.partition
            offset = mensaje.offset
            clave = mensaje.key
            evento = mensaje.value
            temp_c = evento.get("temp_c")

            # Paso 1: Trazabilidad en consola por cada mensaje recibido
            print(
                f"[Partición {particion} | Offset {offset:>3}] "
                f"Vehículo: {clave} | Temp: {temp_c:>5}°C"
            )

            # Paso 2: Detección de anomalía térmica y persistencia inmediata en disco
            if temp_c is not None and temp_c > -18.0:
                print(
                    f"   >>> [ALERTA DE CADENA DE FRÍO] {clave} registró {temp_c}°C "
                    f"(Partición: {particion}, Offset: {offset}) <<<"
                )

                linea_log = (
                    f"ALERTA | Partición: {particion} | Offset: {offset} | "
                    f"Vehículo: {evento.get('vehiculo')} | Temp: {temp_c}°C | "
                    f"Lat: {evento.get('lat')} | Lon: {evento.get('lon')} | "
                    f"Timestamp: {evento.get('timestamp_iso')}\n"
                )
                fichero_log.write(linea_log)
                fichero_log.flush()  # Fuerza la escritura física en disco antes del commit

            # Paso 4: Commit manual tras procesar y guardar (semántica at-least-once)
            consumer.commit()

except KeyboardInterrupt:
    print("\nDeteniendo consumidor por interrupción del usuario...")

finally:
    # Cierre limpio para notificar al coordinador del grupo y disparar reequilibrio inmediato
    consumer.close()
    print("Conexión cerrada correctamente.")
