"""Descarga las dos extracciones de NYC 311. Python 3.9+; solo biblioteca estándar."""
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zipfile import ZipFile, ZIP_DEFLATED
import json
import os
import re
import time
import uuid

API = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
CAMPOS = ("unique_key created_date closed_date agency complaint_type descriptor location_type "
          "incident_zip borough community_board latitude longitude status resolution_description").split()
TIPOS = {"banquetas": "Banqueta", "obstrucciones": "Obstrucción"}
PAGINA = 5000
PALABRAS = ("SIDEWALK", "CURB", "OBSTRUCT")


def pedir(parametros, token=""):
    """Solicita una página JSON y devuelve sus bytes originales y sus registros."""
    cabeceras = {"Accept": "application/json", "User-Agent": "Proyecto-academico-NYC311/1.0"}
    if token:
        cabeceras["X-App-Token"] = token
    solicitud = Request(API + "?" + urlencode(parametros), headers=cabeceras)
    for intento in range(3):
        try:
            with urlopen(solicitud, timeout=95) as respuesta:
                datos = respuesta.read()
            filas = json.loads(datos)
            if not isinstance(filas, list):
                raise ValueError("SODA no devolvió una lista de registros.")
            return datos, filas
        except (HTTPError, URLError, TimeoutError, ConnectionError) as error:
            if isinstance(error, HTTPError) and error.code not in (408, 429, 500, 502, 503, 504):
                raise
            if intento == 2:
                raise
            time.sleep(3 * (2 ** intento))


def filtro_mes(numero):
    """Delimita un mes de altas mediante dos fechas sin solapamiento."""
    inicio = f"2025-{numero:02d}-01"
    fin = f"2025-{numero + 1:02d}-01" if numero < 12 else "2026-01-01"
    return f"created_date >= '{inicio}T00:00:00' AND created_date < '{fin}T00:00:00'"

def explorar(token, paquete):
    """Cuenta las categorías reales de 2025 y guarda las doce consultas de origen."""
    busqueda = " OR ".join(f"upper(complaint_type) like '%{p}%'" for p in PALABRAS)
    totales = Counter()
    for mes in range(1, 13):
        parametros = {
            "$select": "complaint_type,count(*) as n",
            "$where": f"{filtro_mes(mes)} AND ({busqueda})",
            "$group": "complaint_type",
            "$order": "complaint_type",
            "$limit": 50000,
        }
        datos, filas = pedir(parametros, token)
        if len(filas) == 50000:
            raise ValueError("El catálogo alcanzó el límite solicitado. Revisar la paginación de categorías.")
        paquete.writestr(f"exploracion/mes_{mes:02d}.json", datos)
        for fila in filas:
            totales[fila["complaint_type"]] += int(fila["n"])
    return totales


def clasificar(etiqueta):
    """Asigna una fuente a una etiqueta observada y explica la decisión."""
    palabras = set(re.findall(r"[A-Z]+", etiqueta.upper()))
    superficie = bool(palabras & {"SIDEWALK", "CURB"})
    obstaculo = any(p.startswith("OBSTRUCT") for p in palabras)
    if obstaculo and palabras & {"STREET", "SIDEWALK", "CURB"}:
        return "obstrucciones", "La etiqueta identifica una obstrucción de calle, acera o bordillo.", False
    if obstaculo and palabras <= {"OBSTRUCTION", "OBSTRUCTIONS"}:
        return "obstrucciones", "Etiqueta genérica. Se exige evidencia adicional de calle o banqueta.", True
    if (superficie and palabras & {"CONDITION", "BROKEN", "DAMAGE", "DAMAGED", "DEFECT", "DEFECTIVE"}
            and not palabras & {"ROOT", "SEWER", "TREE"}):
        return "banquetas", "La etiqueta describe la condición física de la acera o el bordillo.", False
    return "", "Fuera de la definición operativa o categoría mixta sin atribución inequívoca.", False

def seleccionar_categorias(conteos):
    """Prepara la tabla de decisiones que acompaña a los archivos crudos."""
    decisiones = []
    for categoria, total in sorted(conteos.items()):
        fuente, motivo, acotar = clasificar(categoria)
        decisiones.append({
            "categoria": categoria, "n_2025": total, "fuente": fuente,
            "motivo": motivo, "acotar": acotar,
        })
        print(categoria, total, fuente or "Excluida", motivo, sep=" | ")
    return decisiones


def literal(valor):
    return "'" + valor.replace("'", "''") + "'"

def filtro_fuente(decisiones, fuente):
    """Traduce las categorías elegidas a la condición que se envía a SODA."""
    explicitas = [d["categoria"] for d in decisiones if d["fuente"] == fuente and not d["acotar"]]
    genericas = [d["categoria"] for d in decisiones if d["fuente"] == fuente and d["acotar"]]
    partes = []
    if explicitas:
        partes.append("complaint_type in (" + ",".join(map(literal, explicitas)) + ")")
    if genericas:
        # Un descriptor genérico, por sí solo, no ubica un objeto en el espacio peatonal.
        evidencia = ("upper(location_type) in ('STREET','SIDEWALK','STREET/SIDEWALK','ROADWAY','CURB') "
                     "OR upper(location_type) like '%SIDEWALK%' OR upper(descriptor) like '%SIDEWALK%' "
                     "OR upper(descriptor) like '%STREET OBSTRUCT%' OR upper(descriptor) like '%CURB%'")
        partes.append("(complaint_type in (" + ",".join(map(literal, genericas)) + f") AND ({evidencia}))")
    if not partes:
        raise ValueError(f"No se identificó la fuente {fuente}. Revisar la exploración: {decisiones}")
    return "(" + " OR ".join(partes) + ")"


def descargar_mes(paquete, fuente, mes, filtro, token):
    """Descarga un mes por páginas y verifica los registros frente al conteo de la API."""
    condicion = f"{filtro_mes(mes)} AND {filtro}"
    _, cuenta = pedir({"$select": "count(*) as n", "$where": condicion}, token)
    esperado = int(cuenta[0]["n"])
    paginas = []
    por_categoria = Counter()
    ultima_clave = None

    for offset in range(0, esperado, PAGINA):
        parametros = {
            "$select": ",".join(CAMPOS), "$where": condicion, "$order": "unique_key",
            "$limit": PAGINA, "$offset": offset,
        }
        datos, filas = pedir(parametros, token)
        if len(filas) != min(PAGINA, esperado - offset):
            raise ValueError(f"Cambió el número de filas de {fuente} en el mes {mes}. Repite la captura.")
        claves = [fila["unique_key"] for fila in filas]
        if claves != sorted(claves) or (ultima_clave is not None and claves[0] <= ultima_clave):
            raise ValueError(f"Orden inesperado en {fuente}, mes {mes}, offset {offset}.")
        ultima_clave = claves[-1]

        ruta = f"{fuente}/mes_{mes:02d}_offset_{offset:08d}.json"
        paquete.writestr(ruta, datos)
        paginas.append({"ruta": ruta, "filas": len(filas), "sha256": sha256(datos).hexdigest()})
        por_categoria.update(fila["complaint_type"] for fila in filas)
    return paginas, por_categoria


def descargar_fuente(paquete, fuente, decisiones, token):
    """Recorre los doce meses de una fuente y concilia sus categorías con la exploración."""
    filtro = filtro_fuente(decisiones, fuente)
    paginas = []
    por_categoria = Counter()
    for mes in range(1, 13):
        paginas_mes, conteos_mes = descargar_mes(paquete, fuente, mes, filtro, token)
        paginas.extend(paginas_mes)
        por_categoria.update(conteos_mes)

    total = sum(por_categoria.values())
    if total == 0:
        raise ValueError(f"Fuente sin filas: {fuente}. Revisa el filtro y la exploración.")
    for decision in decisiones:
        if decision["fuente"] == fuente and not decision["acotar"]:
            categoria = decision["categoria"]
            if por_categoria[categoria] != decision["n_2025"]:
                raise ValueError(f"La categoría {categoria} cambió durante la captura. Repite la descarga.")
    print(f"{TIPOS[fuente]}: {total:,} solicitudes en {len(paginas)} páginas.")
    return {"filtro": filtro, "total": total, "paginas": paginas, "por_categoria": dict(por_categoria)}


def descargar(destino, token=""):
    """Guarda un ZIP completo con la exploración, las dos fuentes y su manifiesto."""
    destino = Path(destino)
    destino.parent.mkdir(parents=True, exist_ok=True)
    inicio = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    captura = f"{inicio}_{uuid.uuid4().hex[:8]}"

    with TemporaryDirectory(dir=destino.parent) as temporal:
        parcial = Path(temporal) / "captura.zip"
        with ZipFile(parcial, "w", compression=ZIP_DEFLATED) as paquete:
            conteos = explorar(token, paquete)
            print("Categoría | Reportes de 2025 | Fuente | Decisión")
            decisiones = seleccionar_categorias(conteos)
            fuentes = {}
            for fuente in TIPOS:
                fuentes[fuente] = descargar_fuente(paquete, fuente, decisiones, token)
            manifiesto = {
                "version": 1, "captura": captura, "api": API, "campos": CAMPOS,
                "decisiones": decisiones, "fuentes": fuentes,
                "fin_utc": datetime.now(timezone.utc).isoformat(),
            }
            paquete.writestr("manifiesto.json", json.dumps(manifiesto, ensure_ascii=False, indent=2))
        # El archivo de destino se reemplaza solo si ambas extracciones terminaron.
        parcial.replace(destino)
    return destino


if __name__ == "__main__":
    archivo = Path(__file__).resolve().with_name("nyc311_2025.zip")
    resultado = descargar(archivo, os.environ.get("SOCRATA_APP_TOKEN", ""))
    print("Sube este archivo al Volume en la carpeta entrada:", resultado)
