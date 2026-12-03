"""Bloqueo por clave: las funciones que usan la misma clave se ejecutan de a una.
Claves distintas pueden ejecutarse a la vez.

OJO con el interbloqueo (deadlock): si una operacion necesita varias claves y dos operaciones las piden
en distinto orden ([a, b] y [b, a]), cada una puede quedarse esperando a la otra para siempre."""
import threading

_candados = {}
_maestro = threading.Lock()   # protege el diccionario _candados mientras se crean candados nuevos


def _candado(clave):
    with _maestro:
        if clave not in _candados:
            _candados[clave] = threading.Lock()
        return _candados[clave]


def con_bloqueos(claves, funcion):
    """Toma TODAS las claves de la lista y recien ahi ejecuta funcion(). Devuelve lo que ella devuelva.
    Dos llamadas con claves en distinto orden no deben quedarse trabadas entre si."""
    # 1. sin repetidas y siempre en el mismo orden
    orden = sorted(set(claves))
    tomados = []
    # 2. tomar cada candado en ese orden y recien con todos tomados, ejecutar
    try:
        for clave in orden:
            candado = _candado(clave)
            candado.acquire()
            tomados.append(candado)
        return funcion()
    # 3. soltar siempre, aunque funcion() falle
    finally:
        for candado in reversed(tomados):
            candado.release()
