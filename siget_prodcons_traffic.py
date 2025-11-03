"""
Simulación Productor-Consumidor adaptada al SIGET:
 - Productores: sensores de tráfico que generan lecturas (vehículos por minuto, etc.)
 - Consumidores: módulos de análisis que procesan lecturas para tomar decisiones

Mecanismos:
 - buffer circular protegido por semáforos (empty, full) y un mutex (lock)
 - evita condiciones de carrera y pérdida de datos
"""

import threading
import time
import random
from collections import deque

# ====== Parámetros de la simulación ======
BUFFER_SIZE = 5
NUM_PRODUCERS = 3    # sensores
NUM_CONSUMERS = 2    # módulos de análisis
RUN_TIME = 15        # segundos que correrá la simulación
PRODUCE_INTERVAL = (0.2, 1.0)  # intervalo aleatorio entre producciones (s)
CONSUME_TIME = (0.3, 1.2)      # tiempo aleatorio para procesar (s)

# ====== Estructuras de sincronización ======
buffer = deque(maxlen=BUFFER_SIZE)
mutex = threading.Lock()
empty_slots = threading.Semaphore(BUFFER_SIZE)  # cuántos huecos hay
filled_slots = threading.Semaphore(0)           # cuántos items hay

# Flag para detener hilos limpiamente
stop_event = threading.Event()

def sensor_thread(sensor_id: int):
    """Función de productor - sensor de tráfico"""
    reading_id = 0
    while not stop_event.is_set():
        # Simular tiempo entre lecturas del sensor
        time.sleep(random.uniform(*PRODUCE_INTERVAL))
        reading = {
            'sensor_id': sensor_id,
            'reading_id': reading_id,
            'timestamp': time.time(),
            'vehicles_min': random.randint(0, 120)  # ejemplo de dato
        }

        # Esperar que haya un slot vacío
        empty_slots.acquire()
        with mutex:
            buffer.append(reading)
            print(f"[PROD] Sensor {sensor_id} produjo lectura {reading_id} | buffer_size={len(buffer)}")
        # Indica que hay un item lleno
        filled_slots.release()

        reading_id += 1

def analyzer_thread(analyzer_id: int):
    """Función de consumidor - módulo de análisis"""
    while not stop_event.is_set():
        # Esperar que haya al menos un item lleno
        filled_slots.acquire()
        with mutex:
            if len(buffer) == 0:
                # Esto puede suceder solo si stop_event fue puesto pero semáforos estaban en tránsito
                empty_slots.release()
                continue
            reading = buffer.popleft()
            print(f"  [CONS] Analizador {analyzer_id} consumió lectura {reading['reading_id']} de sensor {reading['sensor_id']} | buffer_size={len(buffer)}")
        # Liberar slot vacío
        empty_slots.release()

        # Procesar (simulado)
        time.sleep(random.uniform(*CONSUME_TIME))
        # Resultado de análisis (por ejemplo: detectar congestión)
        if reading['vehicles_min'] > 80:
            alert = "ALERTA: congestión alta"
        else:
            alert = "OK"
        print(f"    [PROC] Analizador {analyzer_id} procesó lectura {reading['reading_id']} -> {reading['vehicles_min']} v/min -> {alert}")

def main():
    print("=== Iniciando simulación SIGET: Productores (sensores) y Consumidores (analizadores) ===")
    producers = [threading.Thread(target=sensor_thread, args=(i,), daemon=True) for i in range(NUM_PRODUCERS)]
    consumers = [threading.Thread(target=analyzer_thread, args=(i,), daemon=True) for i in range(NUM_CONSUMERS)]

    # Iniciar hilos
    for t in producers + consumers:
        t.start()

    # Ejecutar por RUN_TIME segundos
    start = time.time()
    try:
        while time.time() - start < RUN_TIME:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("Detención por teclado solicitada.")

    # Señalizar parada
    stop_event.set()
    # Para liberar hilos bloqueados en semáforos, liberar suficientes veces
    # Liberar filled_slots para que consumidores que estén bloqueados salgan
    for _ in range(NUM_CONSUMERS):
        filled_slots.release()
    for _ in range(NUM_PRODUCERS):
        empty_slots.release()

    # Dar un breve tiempo para que hilos terminen
    time.sleep(1.0)
    print("=== Simulación finalizada ===")

if __name__ == "__main__":
    main()
