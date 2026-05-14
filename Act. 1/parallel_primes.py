"""
=============================================================
 Ejemplo Práctico: Computación Paralela con Python
 Módulo: multiprocessing
 Descripción:
   Calcula la suma de todos los números primos en el rango
   [0, LIMITE) de dos maneras:
     1. Secuencialmente  → un solo proceso, tarea completa.
     2. En paralelo      → el rango se divide entre varios
                           procesos que trabajan al mismo tiempo.
   Al final se imprime el "speedup" (aceleración real obtenida).
=============================================================
"""

import multiprocessing
import time


# ---------------------------------------------------------------
# Función auxiliar: prueba de primalidad (O(√n))
# ---------------------------------------------------------------
def es_primo(n: int) -> bool:
    """Devuelve True si n es un número primo, False en caso contrario."""
    if n < 2:
        return False
    if n == 2:
        return True
    if n % 2 == 0:   # descartar pares rápidamente
        return False
    # Solo chequeamos divisores impares hasta √n
    for i in range(3, int(n ** 0.5) + 1, 2):
        if n % i == 0:
            return False
    return True


# ---------------------------------------------------------------
# Función de trabajo para cada proceso paralelo
# ---------------------------------------------------------------
def suma_primos_rango(inicio: int, fin: int, cola: multiprocessing.Queue) -> None:
    """
    Suma los primos en [inicio, fin) y deposita el resultado en
    la cola compartida.  Cada proceso hijo llama a esta función
    con su propio sub-rango de datos.
    """
    total = sum(n for n in range(inicio, fin) if es_primo(n))
    cola.put(total)   # comunicación entre procesos vía cola


# ---------------------------------------------------------------
# Modo 1: Ejecución secuencial (referencia de tiempo)
# ---------------------------------------------------------------
def secuencial(limite: int) -> tuple:
    """Calcula la suma de primos hasta `limite` con un solo proceso."""
    t0 = time.time()
    total = sum(n for n in range(limite) if es_primo(n))
    duracion = time.time() - t0
    return total, duracion


# ---------------------------------------------------------------
# Modo 2: Ejecución paralela con multiprocessing
# ---------------------------------------------------------------
def paralelo(limite: int, num_procesos: int) -> tuple:
    """
    Divide [0, limite) en `num_procesos` bloques iguales.
    Cada bloque se procesa en un proceso independiente del SO.
    Los resultados parciales se recogen mediante una Queue.
    """
    tamano_bloque = limite // num_procesos
    cola = multiprocessing.Queue()   # canal de comunicación entre procesos
    procesos = []

    t0 = time.time()

    # ── Fase 1: Crear y lanzar procesos ──────────────────────────
    for i in range(num_procesos):
        rango_inicio = i * tamano_bloque
        # El último proceso toma el remanente (evita perder datos por truncamiento)
        rango_fin = (i + 1) * tamano_bloque if i < num_procesos - 1 else limite

        p = multiprocessing.Process(
            target=suma_primos_rango,
            args=(rango_inicio, rango_fin, cola)
        )
        procesos.append(p)
        p.start()   # <-- aquí empieza la ejecución real en paralelo

    # ── Fase 2: Esperar a que TODOS los procesos terminen ────────
    for p in procesos:
        p.join()    # bloquea hasta que el proceso p finaliza

    # ── Fase 3: Sumar los resultados parciales de la cola ────────
    total = sum(cola.get() for _ in range(num_procesos))
    duracion = time.time() - t0

    return total, duracion


# ---------------------------------------------------------------
# Punto de entrada principal
# ---------------------------------------------------------------
if __name__ == "__main__":
    LIMITE = 500_000    # Buscar primos en [0, 500 000)
    NUM_PROCESOS = 4    # Ajustar según los núcleos del equipo

    print("=" * 57)
    print("   Suma de Números Primos: Secuencial vs. Paralelo")
    print("=" * 57)
    print(f"   Límite de búsqueda : {LIMITE:>10,}")
    print(f"   Procesos paralelos  : {NUM_PROCESOS:>10}")
    print("-" * 57)

    # Ejecutar modo secuencial
    total_sec, t_sec = secuencial(LIMITE)
    print(f"   [Secuencial]  Suma = {total_sec:>14,}  |  {t_sec:.3f} s")

    # Ejecutar modo paralelo
    total_par, t_par = paralelo(LIMITE, NUM_PROCESOS)
    print(f"   [Paralelo]    Suma = {total_par:>14,}  |  {t_par:.3f} s")

    # Verificar consistencia de resultados
    assert total_sec == total_par, "¡Error: los resultados no coinciden!"

    # Calcular speedup teórico de Amdahl vs speedup real
    speedup = t_sec / t_par if t_par > 0 else float("inf")
    eficiencia = speedup / NUM_PROCESOS * 100

    print("-" * 57)
    print(f"   Speedup real        : {speedup:>10.2f}x")
    print(f"   Eficiencia paralela : {eficiencia:>9.1f} %")
    print("=" * 57)
