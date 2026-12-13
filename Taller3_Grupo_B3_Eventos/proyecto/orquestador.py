"""El orquestador de la saga:   python3 orquestador.py
Recibe solicitudes (POST /sagas), ejecuta los pasos de CFG['pasos'] llamando a los servicios,
compensa si algo falla, guarda una bitacora en disco y avisa cada evento por WebSocket (/ws).

Reglas de la saga (iguales para todos los proyectos):
  * Cada llamada a un servicio usa el timeout CFG['timeout_paso'].  Resultado de una llamada:
      'OK' (codigo 200) | 'RECHAZO' (el servicio respondio otro codigo) | 'SIN_RESPUESTA' (timeout o caido)
  * Pasos 'reservar' (compensables): si fallan, se compensa lo ya hecho en orden inverso.
    Si fallo por SIN_RESPUESTA tambien se compensa ESE paso (no sabemos si alcanzo a ejecutarse).
  * Paso pivote ('emitir'): una sola llamada. Si falla, se compensan los pasos anteriores.
  * Ultimo paso ('notificar'): se reintenta hasta CFG['reintentos_final'] veces esperando
    CFG['espera_reintento'] segundos. Si no se logra, la saga termina COMPLETADA_SIN_NOTIFICAR.
  * Las compensaciones se reintentan (hasta CFG['reintentos_comp'] veces) hasta lograrlas.
  * Estado final:  COMPLETADA | COMPENSADA (fallo del paso 1 en adelante) | RECHAZADA (fallo del paso 0)
"""
import json
import os
import threading
import time

from cfg import CAMPO_OP, CAMPO_REC, CAMPO_SOL, CFG, DATOS, ruta, url
from mini import App, ServicioNoDisponible, error, llamar_servicio
from lamport import RelojLamport

app = App('orquestador')
RUTA_BIT = os.path.join(DATOS, 'bitacora.log')
SAGAS = {}            # id de operacion -> saga (diccionario, ver nueva_saga)
EVENTOS = []          # todos los eventos, en orden (cada uno lleva su 'seq')
SEQ = 0               # ultimo numero de secuencia usado
CERROJO = threading.RLock()   # protege SEQ, EVENTOS, la bitacora y los envios por WebSocket
reloj = RelojLamport()


def nueva_saga(op, solicitante, recursos):
    return {'op': op, 'solicitante': solicitante, 'recursos': recursos, 'estado': 'EN_CURSO',
            'fallo': None, 'incierto': False, 'motivo': None,
            'pasos': [{'nombre': p['nombre'], 'estado': 'PENDIENTE'} for p in CFG['pasos']]}


def resumen(s):
    return {'op': s['op'], 'estado': s['estado'], 'motivo': s['motivo'],
            'pasos': [{'nombre': p['nombre'], 'estado': p['estado']} for p in s['pasos']]}


def anotar(entrada):
    """Gancho: agrega datos a cada evento antes de escribirlo (lo usa el modulo extra)."""
    entrada['lamport'] = reloj.tick()
    pass


def hablar(i, accion, cuerpo):
    """Hace la llamada HTTP al servicio i. Devuelve (codigo, datos). Lanza ServicioNoDisponible."""
    cuerpo = dict(cuerpo, lamport=reloj.tick())
    codigo, datos = llamar_servicio(url(i, ruta(i, accion)), 'POST', cuerpo, espera=CFG['timeout_paso'])
    if isinstance(datos, dict) and 'lamport' in datos:
        reloj.recibir(datos['lamport'])
    return codigo, datos


# ------------------------------------------------------------------ bitacora y WebSocket
def registrar(evento):
    """Agrega un evento a la bitacora y lo difunde. evento es un dict con al menos 'tipo' y 'op'."""
    # 1. Dentro de CERROJO: sube SEQ en 1 (global) y arma entrada = dict(evento, seq=SEQ, t=time.time()).
    # 2. Llama a anotar(entrada).
    # 3. Escribela como UNA linea JSON en RUTA_BIT (modo 'a'), haz flush() y os.fsync(...) para que
    # quede en disco aunque el proceso muera de inmediato.
    # 4. Agregala a EVENTOS y llama a difundir(entrada) (todo dentro del mismo CERROJO).
    # 5. Devuelve la entrada.
    global SEQ
    with CERROJO:
            SEQ += 1                                                    
            entrada = dict(evento, seq=SEQ, t=time.time())
            anotar(entrada)                         
            linea = json.dumps(entrada, ensure_ascii=False) + '\n'                    # 2. gancho (reloj de Lamport)
            with open(RUTA_BIT, 'a', encoding='utf-8') as f:            # 3. UNA linea JSON, a disco ya
                f.write(linea)
                f.flush()
                os.fsync(f.fileno())
            EVENTOS.append(entrada)                                     # 4. memoria + pantallas
            difundir(entrada)
            return entrada 


def difundir(entrada):
    """Manda el evento a todas las pantallas conectadas por WebSocket."""
    # Recorre app.conexiones() y envia entrada a cada una con conexion.enviar(entrada).
    # Solo a pantallas que ya recibieron su estado inicial (ver al_conectar): mini.py agrega la conexion
    # antes de llamar a al_conectar, y sin esto un evento podria llegar antes del estado o repetirse.
    for conexion in app.conexiones():
        if getattr(conexion, 'lista', False):
            conexion.enviar(entrada)


def al_conectar(conexion):
    """Se llama cuando una pantalla se conecta a /ws.  conexion.consulta trae lo que vaya despues del ?"""
    # Dentro de CERROJO:
    # a) Envia {'tipo': 'estado', 'seq': SEQ, 'sagas': [resumen(s) para cada saga en SAGAS]}.
    # b) Si la URL trae ?desde=N (conexion.consulta.get('desde')), envia ademas cada evento de
    # EVENTOS con seq > N, en orden: asi una pantalla que se cayo se pone al dia sin repetir nada.
    with CERROJO:       
            conexion.enviar({'tipo': 'estado', 'seq': SEQ, 'sagas': [resumen(s) for s in SAGAS.values()]})
            desde_raw = (conexion.consulta or {}).get('desde')
            if desde_raw is not None:
                try:
                    desde = int(desde_raw)
                except (TypeError, ValueError):
                    desde = None
                if desde is not None:
                    for ev in EVENTOS:
                        if ev.get('seq', 0) > desde:
                         conexion.enviar(ev)
            conexion.lista = True


# ------------------------------------------------------------------ la saga
def llamar_paso(s, n, accion):
    """Ejecuta la accion ('reservar', 'liberar', 'emitir' o 'notificar') del paso n de la saga s.
    Devuelve 'OK', 'RECHAZO' o 'SIN_RESPUESTA' segun las reglas de arriba."""
    # El servicio del paso es CFG['pasos'][n]['servicio'].  El cuerpo es
    # {CAMPO_OP: s['op'], CAMPO_REC: [s['recursos'][min(n, 2)]]}.  Llama con hablar(i, accion, cuerpo).
    # ServicioNoDisponible -> 'SIN_RESPUESTA'.  Codigo 200 -> 'OK'.  Cualquier otro codigo -> 'RECHAZO'.
    i = CFG['pasos'][n]['servicio']
    cuerpo = {CAMPO_OP: s['op'], CAMPO_REC: [s['recursos'][min(n, 2)]]}
    try:
        codigo, _ = hablar(i, accion, cuerpo)
    except ServicioNoDisponible:
        return 'SIN_RESPUESTA'
    return 'OK' if codigo == 200 else 'RECHAZO'


def correr_saga(s):
    """Lleva la saga hasta un estado final. Tambien sirve para RETOMAR una saga a medias (ver recuperar):
    no repitas los pasos que ya estan OK, y si ya hay un fallo registrado (s['fallo']) sigue con la compensacion."""
    # FASE 1 (solo si s['fallo'] es None): recorre los pasos en orden; salta los que ya estan 'OK'.
    # Antes de cada paso registra {'tipo': 'paso_intento', ...}. Intentos: el ultimo paso
    # (reintentable) hasta CFG['reintentos_final'] veces con time.sleep(CFG['espera_reintento']);
    # los demas, uno solo. Si da 'OK': marca el paso OK y registra 'paso_ok'.
    # Si falla un paso reintentable: estado COMPLETADA_SIN_NOTIFICAR y termina.
    # Si falla otro: guarda s['fallo']=n, s['incierto']=(resultado == 'SIN_RESPUESTA'), s['motivo'],
    # registra 'paso_fallo' (con 'paso', 'motivo' e 'incierto') y pasa a la fase 2.
    # Si todos dan OK: estado COMPLETADA.
    # FASE 2 (compensacion): desde el paso fallado hacia atras, compensa (accion = pasos[n]['compensa'])
    # los pasos que estan OK, y tambien el fallado si s['incierto']. Cada compensacion se reintenta
    # (CFG['reintentos_comp'], con espera) hasta 'OK'; luego marca 'COMPENSADO' y registra 'comp_ok'.
    # Estado final: RECHAZADA si fallo el paso 0, COMPENSADA en otro caso.
    # AL TERMINAR: s['estado'] = el estado final y registra {'tipo': 'fin', 'op': ..., 'estado': ...}.
    pasos, op = CFG['pasos'], s['op']

    # FASE 1: avanzar en orden, saltando lo que ya esta OK (por si se retoma tras una caida)
    if s['fallo'] is None:
        for n, p in enumerate(pasos):
            if s['pasos'][n]['estado'] == 'OK':
                continue
            intentos = CFG['reintentos_final'] if p.get('reintentable') else 1
            for k in range(intentos):
                if k:
                    time.sleep(CFG['espera_reintento'])
                registrar({'tipo': 'paso_intento', 'op': op, 'paso': n, 'nombre': p['nombre'], 'intento': k + 1})
                resultado = llamar_paso(s, n, p['accion'])
                if resultado == 'OK':
                    break
            if resultado == 'OK':
                s['pasos'][n]['estado'] = 'OK'
                registrar({'tipo': 'paso_ok', 'op': op, 'paso': n, 'nombre': p['nombre']})
                continue
            s['pasos'][n]['estado'] = 'FALLO'
            s['motivo'] = '%s en %s' % (resultado, p['nombre'])
            if p.get('reintentable'):
                # ya paso el pivote: no se compensa, solo queda sin notificar
                return terminar(s, 'COMPLETADA_SIN_NOTIFICAR')
            s['fallo'], s['incierto'] = n, resultado == 'SIN_RESPUESTA'
            registrar({'tipo': 'paso_fallo', 'op': op, 'paso': n, 'nombre': p['nombre'],
                       'motivo': s['motivo'], 'incierto': s['incierto']})
            break
        else:
            return terminar(s, 'COMPLETADA')

    # FASE 2: compensar en orden inverso lo hecho (y el paso fallado si no se sabe si alcanzo a ejecutarse)
    for n in range(s['fallo'], -1, -1):
        p, paso = pasos[n], s['pasos'][n]
        pendiente = paso['estado'] == 'OK' or (n == s['fallo'] and s['incierto'] and paso['estado'] != 'COMPENSADO')
        if not pendiente or 'compensa' not in p:     # el pivote no se compensa
            continue
        for _ in range(CFG['reintentos_comp']):
            if llamar_paso(s, n, p['compensa']) == 'OK':
                paso['estado'] = 'COMPENSADO'
                registrar({'tipo': 'comp_ok', 'op': op, 'paso': n, 'nombre': p['nombre']})
                break
            time.sleep(CFG['espera_reintento'])
    terminar(s, 'RECHAZADA' if s['fallo'] == 0 else 'COMPENSADA')


def terminar(s, estado):
    """Fija el estado final y registra 'fin' bajo el mismo cerrojo, para que nunca se vea uno sin el otro."""
    with CERROJO:
        s['estado'] = estado
        registrar({'tipo': 'fin', 'op': s['op'], 'estado': estado})


def recuperar():
    """Se llama al arrancar. Lee la bitacora (si existe), reconstruye SAGAS, SEQ y EVENTOS, y vuelve a
    lanzar (en hilos) las sagas que quedaron a medias."""
    # 1. Si no existe RUTA_BIT no hay nada que hacer. Si existe, lee cada linea (ignora una linea
    # cortada al final: json invalido). Cada entrada va a EVENTOS y SEQ = el mayor 'seq' visto.
    # 2. Reconstruye cada saga siguiendo los eventos: 'inicio' (usa nueva_saga con 'solicitante' y
    # 'recursos'), 'paso_ok' -> paso OK, 'paso_fallo' -> paso FALLO y s['fallo'], s['incierto'],
    # s['motivo'], 'comp_ok' -> paso COMPENSADO, 'fin' -> s['estado'].
    # 3. Para cada saga que siga EN_CURSO lanza threading.Thread(target=correr_saga, args=(s,)).
    global SEQ
    if not os.path.exists(RUTA_BIT):
        return
    with open(RUTA_BIT, encoding='utf-8') as f:
        lineas = f.readlines()
    if lineas and not lineas[-1].endswith('\n'):
        # la ultima linea quedo cortada: se cierra para que lo nuevo no se pegue a ella
        with open(RUTA_BIT, 'a', encoding='utf-8') as f:
            f.write('\n')
    with CERROJO:
        mayor_lamport = 0
        for linea in lineas:
            try:
                e = json.loads(linea)
            except ValueError:
                continue
            EVENTOS.append(e)
            SEQ = max(SEQ, e.get('seq', 0))
            mayor_lamport = max(mayor_lamport, e.get('lamport', 0))
            tipo, op = e.get('tipo'), e.get('op')
            if tipo == 'inicio':
                SAGAS[op] = nueva_saga(op, e.get('solicitante'), e.get('recursos'))
                continue
            s = SAGAS.get(op)
            if s is None:
                continue
            if tipo == 'paso_ok':
                s['pasos'][e['paso']]['estado'] = 'OK'
            elif tipo == 'paso_fallo':
                s['pasos'][e['paso']]['estado'] = 'FALLO'
                s['fallo'], s['incierto'], s['motivo'] = e['paso'], e.get('incierto', False), e.get('motivo')
            elif tipo == 'comp_ok':
                s['pasos'][e['paso']]['estado'] = 'COMPENSADO'
            elif tipo == 'fin':
                s['estado'] = e['estado']
        reloj.recibir(mayor_lamport)          # el reloj sigue desde donde quedo, no vuelve a 0
        pendientes = [s for s in SAGAS.values() if s['estado'] == 'EN_CURSO']
    for s in pendientes:
        threading.Thread(target=correr_saga, args=(s,), daemon=True).start()


# ------------------------------------------------------------------ lo de abajo ya viene resuelto
@app.get('/salud')
def salud(s):
    return 200, {'servicio': 'orquestador', 'ok': True, 'sagas': len(SAGAS)}


@app.post('/sagas')
def crear(s):
    c = s.cuerpo or {}
    op, sol, rec = c.get(CAMPO_OP), c.get(CAMPO_SOL), c.get(CAMPO_REC)
    if not (isinstance(op, str) and op and isinstance(sol, str) and sol and isinstance(rec, list)
            and len(rec) == 3 and all(isinstance(r, str) and r for r in rec)):
        return error(400, 'solicitud_invalida', 'se necesita %s, %s y %s (lista de 3)' % (CAMPO_OP, CAMPO_SOL, CAMPO_REC))
    with CERROJO:
        if op in SAGAS:                                 # mismo id: es la misma solicitud, no se repite
            return 200, resumen(SAGAS[op])
        saga = nueva_saga(op, sol, rec)
        SAGAS[op] = saga
        registrar({'tipo': 'inicio', 'op': op, 'solicitante': sol, 'recursos': rec})
    threading.Thread(target=correr_saga, args=(saga,), daemon=True).start()
    return 202, resumen(saga)


@app.get('/sagas/<op>')
def ver(s):
    saga = SAGAS.get(s.parametros['op'])
    return (200, resumen(saga)) if saga else error(404, 'saga_no_existe', 'no existe esa operacion')


@app.get('/sagas')
def listar(s):
    return 200, [resumen(x) for x in SAGAS.values()]


app.websocket('/ws', al_conectar)


if __name__ == '__main__':
    try:
        recuperar()
    except NotImplementedError:
        print('AVISO: recuperar() todavia no esta implementada; el orquestador arranca sin recuperar la bitacora', flush=True)
    app.ejecutar(CFG['puertos']['orquestador'])
