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

Los demás archivos ya vienen resueltos y no se modifican (`mini.py`, `almacen.py`, `cfg.py`, `wscliente.py`, `pantalla.py`, `cliente.py`, `iniciar.py`, `prueba.py`).

## Servicios

| id | puerto | ruta base | BD | capacidad |
|---|---|---|---|---|
| sala | 4101 | /salas | kv | 4 |
| sonido | 4102 | /equipos | sql | 3 |
| catering | 4103 | /servicios | kv | 4 |

## Integrantes
- `Jordan Lefimil` : Servicio.py y Websocket
- `Pablo Valladares` :  lamport.py 
- `Cristian Gutierrez` : Gateway.py, Depuracion y Levantar el proyecto
- `Ivan Collao` : todo Saga en Orquestador.py 

## Comparacion Teorica
"porque se uso SAGA en vez de solo 2PC?"

Los tres servicios (sala, catering y sonido) cuentan con su propio almacen y en bases de datos
distintas, por lo que esto genera que el proceso para que funcionen sea muy lento, al usar Saga, 
pueden funcionar de manera mas independiente reduciendo el costo de tiempo, permitiendo que los 
sistemas puedan funcionar de manera paralela sin generar errores, especialmente que el 
coordinador se caiga, porque con 2PC todo el sistema se cae, mientras que con Saga al ser sus 
procesos mas atomicos, pueden responder con una compensacion hasta que el servicio de coordinador se reactive:

- Consistencia: el orquestador registra los eventos en una bitacora, por lo que si se cae, 
ya sabe por donde hay que volver a empezar

- Disponibilidad: hay Timeout en el Gateway, asi que el sistema de ingresos de solicitud no se
 cae, aunque eso no implica que los acepte, ademas que si no termina un proceso, al ser Saga,
 hay un sistema de compensacion ante errores

- Particion: el orquestador se cae y las solicitudes quedan sin respuesta, por lo que estas aunque
 se ingresen, por el Timeout no se aceptan directamente en el caso de nuevas solicitudes, pero da 
 tiempo a los otros procesos a terminar o compenzar cuando sea necesario.
