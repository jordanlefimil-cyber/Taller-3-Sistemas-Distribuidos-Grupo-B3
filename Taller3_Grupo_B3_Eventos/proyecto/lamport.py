"""Reloj logico de Lamport (Clase 9).  Cada proceso tiene UN reloj; todos los eventos lo hacen avanzar.
Reglas:  evento local o envio  -> contador += 1  (y se usa ese valor)
         recepcion de mensaje con valor v -> contador = max(contador, v) + 1"""
import threading


class RelojLamport:
    def __init__(self):
        self._v = 0
        self._m = threading.Lock()

    def tick(self):
        """Evento local o de envio: avanza el reloj en 1 y devuelve el nuevo valor."""
        with self._m:
            self._v += 1
            return self._v

    def recibir(self, v):
        """Llego un mensaje con el reloj v del otro proceso: aplica la regla de recepcion y devuelve el valor."""
        valor_entrante = v if isinstance(v, (int, float)) and not isinstance(v, bool) else 0
        with self._m:
            self._v = max(self._v, int(valor_entrante)) + 1
            return self._v

    def valor(self):
        """Valor actual SIN avanzar el reloj."""
        with self._m:
            return self._v