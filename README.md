# Taller-3-Sistemas-Distribuidos-Grupo-B3
# Centro de eventos: organización de un evento

Todo el contrato (rutas, campos, puertos, capacidades) vive en `config.json`: **no lo edites**.

## Cómo se corre

    python3 iniciar.py     # levanta todo y lo reinicia si algo se cae
    python3 prueba.py      # verificador automático; escribe salida.txt

## Archivos que debes completar (busca `TODO`)

- `bloqueo.py`, `servicio.py` (los 3 servicios son el mismo programa)
- `orquestador.py`, `gateway.py`
- `lamport.py` (módulo extra: Relojes lógicos de Lamport)

Al terminar, **agrega al final de este README** los integrantes del grupo, el reparto de tareas y la comparación teórica pedida en el enunciado técnico.

Los demás archivos ya vienen resueltos y no se modifican (`mini.py`, `almacen.py`, `cfg.py`, `wscliente.py`, `pantalla.py`, `cliente.py`, `iniciar.py`, `prueba.py`).

## Servicios

| id | puerto | ruta base | BD | capacidad |
|---|---|---|---|---|
| sala | 4101 | /salas | kv | 4 |
| sonido | 4102 | /equipos | sql | 3 |
| catering | 4103 | /servicios | kv | 4 |

## Integrantes del grupo
- **[LEFIMIL ASTETE, JORDÁN PATRICIO]**
- **[GUTIERREZ FUENTES, CRISTIAN FERNANDO]**
- **[COLLAO MONTERO, IVAN OSVALDO MAXIMILIANO]**
- **[VALLADARES MAMANI, PABLO DANIEL]**

## Reparto de tareas
- **`bloqueo.py` y `servicio.py`:** **[LEFIMIL ASTETE, JORDÁN PATRICIO]**
- **`gateway.py`:** **[Nombre(s)]**
- **`orquestador.py`:** **[Nombre(s)]**
- **`lamport.py`:** **[VALLADARES MAMANI, PABLO DANIEL]**
- **Pruebas, depuración y `salida.txt`:** **[Nombre(s)]**

## Comparación teórica: Saga vs. 2PC y particiones de red (CAP)

### Saga vs. Commit en Dos Fases (2PC)
Usamos una **saga** en lugar de **2PC** porque cada servicio (*sala*, *sonido* y *catering*) administra su propio almacén y estado de forma independiente[cite: 4]. En 2PC, el coordinador mantiene bloqueos y recursos retenidos de forma síncrona mientras todos los participantes preparan y confirman, lo que acopla los servicios y reduce la disponibilidad si alguno falla o tarda. Con la saga, cada paso avanza y, si falla una reserva o el pivote (`emitir` en el paso 3) —o hay `SIN_RESPUESTA`—, se compensa en orden inverso (`soltar`) reintentando hasta 30 veces cada 0,3 s[cite: 4, 5]. Una vez emitido el pivote no hay vuelta atrás, el último paso (`notificar`) se reintenta hasta 4 veces (terminando en `COMPLETADA_SIN_NOTIFICAR` si no resulta), y la bitácora persistente (`datos/bitacora.log` con `flush` y `fsync`) permite retomar sagas tras un reinicio sin repetir pasos ya hechos.

### Efecto de un corte de red según CAP
Si se corta la red (partición **P**) entre el orquestador y un servicio, el sistema debe priorizar entre **Consistencia (C)** o **Disponibilidad (A)** en las operaciones afectadas[cite: 4]. Ante un *timeout* de 2,0 s o falta de respuesta (`SIN_RESPUESTA`), el orquestador prioriza la **consistencia** del estado y los cupos: compensa lo ya reservado para no dejar recursos colgados ni estados ambiguos (o marca `COMPLETADA_SIN_NOTIFICAR` si falla la notificación final tras los reintentos)[cite: 5]. Si en cambio se prioriza **disponibilidad** consultando estados locales o reintentando mientras dura el corte, puede haber respuestas parciales o desactualizadas hasta que vuelva la red, momento en que la idempotencia por `id_evento` y la bitácora ayudan a mantener la coherencia al reanudar.
